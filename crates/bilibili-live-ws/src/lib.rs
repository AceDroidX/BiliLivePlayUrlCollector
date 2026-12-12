pub mod connection;
pub mod error;
pub mod event;
pub mod extra;
pub mod options;
pub mod protocol;
pub mod tcp;
pub mod ws;

pub use connection::{KeepLiveConnection, LiveConnection};
pub use error::{Error, Result};
pub use event::{LiveEvent, RoomChangeEvent};
pub use extra::{
    DanmuConf, DanmuHost, DanmuInfoData, get_conf, get_conf_with_client, get_room_id,
    get_room_id_with_client,
};
pub use options::{
    DEFAULT_TCP_HOST, DEFAULT_TCP_PORT, DEFAULT_WS_ADDRESS, KeepLiveOptions, LiveOptions,
    TcpOptions, WsOptions,
};
pub use protocol::{
    AuthBody, HEADER_LEN, OP_AUTH, OP_AUTH_REPLY, OP_HEARTBEAT, OP_HEARTBEAT_REPLY, OP_MESSAGE,
    PROTO_BROTLI, PROTO_HEARTBEAT, PROTO_JSON, PROTO_ZLIB, Packet, cut_frames, decode_packet,
    encode_heartbeat, encode_join, encode_join_value, encode_packet,
};
pub use tcp::{KeepLiveTcp, LiveTcp, TcpOptionsFuture};
pub use ws::{KeepLiveWs, LiveWs, WsOptionsFuture};

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::Duration;

    use flate2::Compression;
    use flate2::write::ZlibEncoder;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;

    fn make_frame(protocol: u16, operation: u32, body: &[u8]) -> Vec<u8> {
        let total = (HEADER_LEN + body.len()) as u32;
        let mut buf = Vec::with_capacity(total as usize);
        buf.extend_from_slice(&total.to_be_bytes());
        buf.extend_from_slice(&(HEADER_LEN as u16).to_be_bytes());
        buf.extend_from_slice(&protocol.to_be_bytes());
        buf.extend_from_slice(&operation.to_be_bytes());
        buf.extend_from_slice(&1u32.to_be_bytes());
        buf.extend_from_slice(body);
        buf
    }

    #[test]
    fn test_encode_and_decode_basic_packets() {
        let hb = encode_heartbeat();
        assert_eq!(hb.len(), HEADER_LEN);
        assert_eq!(u32::from_be_bytes(hb[0..4].try_into().unwrap()), 16);
        assert_eq!(u32::from_be_bytes(hb[8..12].try_into().unwrap()), OP_HEARTBEAT);

        let auth = AuthBody::new(21452505, 123, 3, Some("tok".into()), Some("buv".into()));
        let join = encode_join(&auth).unwrap();
        assert_eq!(u32::from_be_bytes(join[8..12].try_into().unwrap()), OP_AUTH);
        let parsed: AuthBody = serde_json::from_slice(&join[HEADER_LEN..]).unwrap();
        assert_eq!(parsed, auth);

        let welcome = make_frame(PROTO_HEARTBEAT, OP_AUTH_REPLY, b"{}");
        let hb_reply = make_frame(PROTO_HEARTBEAT, OP_HEARTBEAT_REPLY, &4242u32.to_be_bytes());
        let msg = make_frame(
            PROTO_JSON,
            OP_MESSAGE,
            br#"{"cmd":"LIVE","roomid":21452505}"#,
        );

        let mut combined = Vec::new();
        combined.extend_from_slice(&welcome);
        combined.extend_from_slice(&hb_reply);
        combined.extend_from_slice(&msg);

        let packets = decode_packet(&combined).unwrap();
        assert_eq!(packets.len(), 3);
        assert_eq!(packets[0], Packet::Welcome);
        assert_eq!(packets[1], Packet::Heartbeat(4242));
        assert_eq!(
            packets[2],
            Packet::Message(json!({"cmd": "LIVE", "roomid": 21452505}))
        );
    }

    #[test]
    fn test_decode_zlib_and_brotli_nested_packets() {
        let m1 = make_frame(PROTO_JSON, OP_MESSAGE, br#"{"cmd":"LIVE","roomid":1}"#);
        let m2 = make_frame(
            PROTO_JSON,
            OP_MESSAGE,
            r#"{"cmd":"ROOM_CHANGE","data":{"title":"新标题","area_name":"主机游戏"}}"#.as_bytes(),
        );
        let mut inner = Vec::new();
        inner.extend_from_slice(&m1);
        inner.extend_from_slice(&m2);

        // Zlib
        let mut zenc = ZlibEncoder::new(Vec::new(), Compression::default());
        zenc.write_all(&inner).unwrap();
        let zbytes = zenc.finish().unwrap();
        let zframe = make_frame(PROTO_ZLIB, OP_MESSAGE, &zbytes);
        let zpackets = decode_packet(&zframe).unwrap();
        assert_eq!(zpackets.len(), 2);

        // Brotli
        let mut bbytes = Vec::new();
        {
            let mut benc = brotli::CompressorWriter::new(&mut bbytes, 4096, 4, 22);
            benc.write_all(&inner).unwrap();
        }
        let bframe = make_frame(PROTO_BROTLI, OP_MESSAGE, &bbytes);
        let bpackets = decode_packet(&bframe).unwrap();
        assert_eq!(bpackets.len(), 2);

        let ev = LiveEvent::from_message(match &bpackets[1] {
            Packet::Message(v) => v.clone(),
            _ => panic!("expected message"),
        });
        let rc = ev.as_room_change().unwrap();
        assert_eq!(rc.title.as_deref(), Some("新标题"));
        assert_eq!(rc.area_name.as_deref(), Some("主机游戏"));
    }

    #[test]
    fn test_danmu_cmd_normalization() {
        let ev = LiveEvent::from_message(json!({"cmd": "DANMU_MSG:4:0:2:2:2:0", "info": []}));
        assert_eq!(ev.cmd(), Some("DANMU_MSG"));
    }

    #[tokio::test]
    async fn test_live_tcp_mock_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            assert!(n >= HEADER_LEN);
            assert_eq!(u32::from_be_bytes(buf[8..12].try_into().unwrap()), OP_AUTH);

            // Send Welcome + Live message
            sock.write_all(&make_frame(PROTO_HEARTBEAT, OP_AUTH_REPLY, b"{}"))
                .await
                .unwrap();

            // Expect initial heartbeat
            let n = sock.read(&mut buf).await.unwrap();
            assert!(n >= HEADER_LEN);
            assert_eq!(
                u32::from_be_bytes(buf[8..12].try_into().unwrap()),
                OP_HEARTBEAT
            );

            sock.write_all(&make_frame(
                PROTO_HEARTBEAT,
                OP_HEARTBEAT_REPLY,
                &999u32.to_be_bytes(),
            ))
            .await
            .unwrap();
            sock.write_all(&make_frame(
                PROTO_JSON,
                OP_MESSAGE,
                br#"{"cmd":"LIVE","roomid":21452505}"#,
            ))
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let conn = LiveTcp::connect(
            21452505,
            TcpOptions {
                host: addr.ip().to_string(),
                port: addr.port(),
                live: LiveOptions::default(),
            },
        );
        let mut rx = conn.subscribe();

        let mut got_live = false;
        let mut got_hb = false;
        let mut got_live_cmd = false;

        for _ in 0..10 {
            let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            match ev {
                LiveEvent::Live => got_live = true,
                LiveEvent::Heartbeat(999) => got_hb = true,
                ev if ev.is_live_start() => {
                    got_live_cmd = true;
                    break;
                }
                _ => {}
            }
        }

        assert!(got_live && got_hb && got_live_cmd);
        assert_eq!(conn.online(), 999);
        conn.close();
    }

    #[tokio::test]
    async fn test_live_ws_mock_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let auth = ws.next().await.unwrap().unwrap();
            assert!(matches!(auth, Message::Binary(_)));

            ws.send(Message::Binary(
                make_frame(PROTO_HEARTBEAT, OP_AUTH_REPLY, b"{}").into(),
            ))
            .await
            .unwrap();
            let hb = ws.next().await.unwrap().unwrap();
            assert!(matches!(hb, Message::Binary(_)));

            ws.send(Message::Binary(
                make_frame(PROTO_HEARTBEAT, OP_HEARTBEAT_REPLY, &777u32.to_be_bytes()).into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Binary(
                make_frame(
                    PROTO_JSON,
                    OP_MESSAGE,
                    br#"{"cmd":"PREPARING","roomid":21452505}"#,
                )
                .into(),
            ))
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let conn = LiveWs::connect(
            21452505,
            WsOptions {
                address: format!("ws://{addr}/sub"),
                live: LiveOptions::default(),
            },
        );
        let mut rx = conn.subscribe();

        let mut got_preparing = false;
        for _ in 0..10 {
            let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            if ev.is_preparing() {
                got_preparing = true;
                break;
            }
        }

        assert!(got_preparing);
        assert_eq!(conn.online(), 777);
        conn.close();
    }
}
