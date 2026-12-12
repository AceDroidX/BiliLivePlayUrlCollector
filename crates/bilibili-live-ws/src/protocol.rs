use std::io::Read;

use flate2::read::ZlibDecoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};

pub const HEADER_LEN: usize = 16;
const MAX_RECURSION_DEPTH: usize = 4;

pub const OP_HEARTBEAT: u32 = 2;
pub const OP_HEARTBEAT_REPLY: u32 = 3;
pub const OP_MESSAGE: u32 = 5;
pub const OP_AUTH: u32 = 7;
pub const OP_AUTH_REPLY: u32 = 8;

pub const PROTO_JSON: u16 = 0;
pub const PROTO_HEARTBEAT: u16 = 1;
pub const PROTO_ZLIB: u16 = 2;
pub const PROTO_BROTLI: u16 = 3;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuthBody {
    pub uid: u64,
    pub roomid: u64,
    pub protover: u16,
    pub platform: String,
    #[serde(rename = "type")]
    pub client_type: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub buvid: Option<String>,
}

impl AuthBody {
    pub fn new(
        roomid: u64,
        uid: u64,
        protover: u16,
        key: Option<String>,
        buvid: Option<String>,
    ) -> Self {
        Self {
            uid,
            roomid,
            protover,
            platform: "web".to_string(),
            client_type: 2,
            key,
            buvid,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Packet {
    Welcome,
    Heartbeat(u32),
    Message(Value),
    Unknown {
        protocol: u16,
        operation: u32,
        body: Vec<u8>,
    },
}

pub fn encode_packet(operation: u32, body: &[u8]) -> Vec<u8> {
    let total_len = (HEADER_LEN + body.len()) as u32;
    let mut buf = Vec::with_capacity(total_len as usize);
    buf.extend_from_slice(&total_len.to_be_bytes());
    buf.extend_from_slice(&(HEADER_LEN as u16).to_be_bytes());
    buf.extend_from_slice(&1u16.to_be_bytes());
    buf.extend_from_slice(&operation.to_be_bytes());
    buf.extend_from_slice(&1u32.to_be_bytes());
    buf.extend_from_slice(body);
    buf
}

pub fn encode_heartbeat() -> Vec<u8> {
    encode_packet(OP_HEARTBEAT, b"")
}

pub fn encode_join(auth: &AuthBody) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(auth)?;
    Ok(encode_packet(OP_AUTH, &body))
}

pub fn encode_join_value(auth: &Value) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(auth)?;
    Ok(encode_packet(OP_AUTH, &body))
}

pub fn cut_frames(buf: &[u8]) -> Result<Vec<&[u8]>> {
    let mut frames = Vec::new();
    let mut offset = 0;

    while offset < buf.len() {
        if buf.len() - offset < HEADER_LEN {
            return Err(Error::InvalidPacket(format!(
                "truncated frame header at offset {offset}: remaining {} bytes",
                buf.len() - offset
            )));
        }

        let size = u32::from_be_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ]) as usize;

        if size < HEADER_LEN || offset + size > buf.len() {
            return Err(Error::InvalidPacket(format!(
                "invalid frame size {size} at offset {offset} (buffer len {})",
                buf.len()
            )));
        }

        frames.push(&buf[offset..offset + size]);
        offset += size;
    }

    Ok(frames)
}

pub fn decode_packet(buf: &[u8]) -> Result<Vec<Packet>> {
    decode_packet_inner(buf, 0)
}

fn decode_packet_inner(buf: &[u8], depth: usize) -> Result<Vec<Packet>> {
    if depth > MAX_RECURSION_DEPTH {
        return Err(Error::RecursionLimit);
    }

    let mut out = Vec::new();
    for frame in cut_frames(buf)? {
        let header_len = u16::from_be_bytes([frame[4], frame[5]]) as usize;
        let body_start = if header_len >= HEADER_LEN && header_len <= frame.len() {
            header_len
        } else {
            HEADER_LEN
        };
        let protocol = u16::from_be_bytes([frame[6], frame[7]]);
        let operation = u32::from_be_bytes([frame[8], frame[9], frame[10], frame[11]]);
        let body = &frame[body_start..];

        match protocol {
            PROTO_ZLIB => {
                let decompressed = decompress_zlib(body)?;
                let nested = decode_packet_inner(&decompressed, depth + 1)?;
                out.extend(nested);
            }
            PROTO_BROTLI => {
                let decompressed = decompress_brotli(body)?;
                let nested = decode_packet_inner(&decompressed, depth + 1)?;
                out.extend(nested);
            }
            PROTO_JSON => match operation {
                OP_AUTH_REPLY => out.push(Packet::Welcome),
                OP_MESSAGE => {
                    let val: Value = serde_json::from_slice(body)?;
                    out.push(Packet::Message(val));
                }
                _ => out.push(Packet::Unknown {
                    protocol,
                    operation,
                    body: body.to_vec(),
                }),
            },
            PROTO_HEARTBEAT => match operation {
                OP_AUTH_REPLY => out.push(Packet::Welcome),
                OP_HEARTBEAT_REPLY if body.len() >= 4 => {
                    let online = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                    out.push(Packet::Heartbeat(online));
                }
                _ => out.push(Packet::Unknown {
                    protocol,
                    operation,
                    body: body.to_vec(),
                }),
            },
            _ => out.push(Packet::Unknown {
                protocol,
                operation,
                body: body.to_vec(),
            }),
        }
    }

    Ok(out)
}

fn decompress_zlib(data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = ZlibDecoder::new(data);
    let mut out = Vec::new();
    decoder
        .read_to_end(&mut out)
        .map_err(|e| Error::Decompress(format!("zlib: {e}")))?;
    Ok(out)
}

fn decompress_brotli(data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = brotli::Decompressor::new(data, 4096);
    let mut out = Vec::new();
    decoder
        .read_to_end(&mut out)
        .map_err(|e| Error::Decompress(format!("brotli: {e}")))?;
    Ok(out)
}
