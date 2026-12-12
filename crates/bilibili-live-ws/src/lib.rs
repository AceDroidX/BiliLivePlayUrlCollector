pub mod connection;
pub mod error;
pub mod event;
#[cfg(feature = "extra")]
pub mod extra;
pub mod options;
pub mod protocol;
#[cfg(feature = "tcp")]
pub mod tcp;
#[cfg(feature = "ws")]
pub mod ws;

pub use connection::{DEFAULT_EVENT_CHANNEL_CAPACITY, KeepLiveConnection, LiveConnection};
pub use error::{Error, Result};
pub use event::{LiveEvent, RoomChangeEvent};
#[cfg(feature = "extra")]
pub use extra::{
    DanmuConf, DanmuHost, DanmuInfoData, WbiKeys, WbiSigner, enc_wbi, encode_uri_component,
    extract_cookie_value, extract_key_from_url, get_conf_with_wbi, get_mixin_key, get_room_id,
    get_room_id_with_client,
};
#[cfg(feature = "tcp")]
pub use options::TcpOptions;
#[cfg(feature = "ws")]
pub use options::WsOptions;
pub use options::{
    DEFAULT_TCP_HOST, DEFAULT_TCP_PORT, DEFAULT_WS_ADDRESS, KeepLiveOptions, LiveOptions,
};
pub use protocol::{
    AuthBody, HEADER_LEN, OP_AUTH, OP_AUTH_REPLY, OP_HEARTBEAT, OP_HEARTBEAT_REPLY, OP_MESSAGE,
    PROTO_BROTLI, PROTO_HEARTBEAT, PROTO_JSON, PROTO_ZLIB, Packet, cut_frames, decode_packet,
    encode_heartbeat, encode_join, encode_join_value, encode_packet,
};
#[cfg(feature = "tcp")]
pub use tcp::{KeepLiveTcp, LiveTcp, TcpOptionsFuture};
#[cfg(feature = "ws")]
pub use ws::{KeepLiveWs, LiveWs, WsOptionsFuture};

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::ZlibEncoder;
    use serde_json::json;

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
        assert_eq!(
            u32::from_be_bytes(hb[8..12].try_into().unwrap()),
            OP_HEARTBEAT
        );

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

    #[cfg(feature = "tcp")]
    #[tokio::test]
    async fn test_live_tcp_mock_server() {
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            assert!(n >= HEADER_LEN);
            assert_eq!(u32::from_be_bytes(buf[8..12].try_into().unwrap()), OP_AUTH);

            sock.write_all(&make_frame(PROTO_HEARTBEAT, OP_AUTH_REPLY, b"{}"))
                .await
                .unwrap();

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

    #[cfg(feature = "ws")]
    #[tokio::test]
    async fn test_live_ws_custom_headers_and_mock_server() {
        use futures_util::{SinkExt, StreamExt};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_hdr_async;
        use tokio_tungstenite::tungstenite::Message;
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_ua = Arc::new(Mutex::new(None::<String>));
        let seen_ua_srv = Arc::clone(&seen_ua);

        tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut ws = accept_hdr_async(sock, move |req: &Request, resp: Response| {
                let ua = req
                    .headers()
                    .get("user-agent")
                    .and_then(|v| v.to_str().ok())
                    .map(String::from);
                *seen_ua_srv.lock().unwrap() = ua;
                Ok(resp)
            })
            .await
            .unwrap();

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
                headers: vec![("User-Agent".into(), "BiliCustomUA/1.0".into())],
                use_system_proxy: false,
                ..WsOptions::default()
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
        assert_eq!(seen_ua.lock().unwrap().as_deref(), Some("BiliCustomUA/1.0"));
        conn.close();
    }

    #[cfg(feature = "ws")]
    #[tokio::test]
    async fn test_live_ws_http_connect_proxy() {
        use futures_util::{SinkExt, StreamExt};
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        use tokio_tungstenite::accept_async;
        use tokio_tungstenite::tungstenite::Message;

        // 1. Target mock WS server
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target_listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (sock, _) = target_listener.accept().await.unwrap();
            let mut ws = accept_async(sock).await.unwrap();
            let _auth = ws.next().await.unwrap().unwrap();
            ws.send(Message::Binary(
                make_frame(PROTO_HEARTBEAT, OP_AUTH_REPLY, b"{}").into(),
            ))
            .await
            .unwrap();
            let _hb = ws.next().await.unwrap().unwrap();
            ws.send(Message::Binary(
                make_frame(PROTO_HEARTBEAT, OP_HEARTBEAT_REPLY, &555u32.to_be_bytes()).into(),
            ))
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        // 2. Mock HTTP CONNECT proxy server
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut client_sock, _) = proxy_listener.accept().await.unwrap();
            let mut req_buf = Vec::new();
            let mut b = [0u8; 1];
            while !req_buf.ends_with(b"\r\n\r\n") {
                client_sock.read_exact(&mut b).await.unwrap();
                req_buf.push(b[0]);
            }
            let req_str = String::from_utf8_lossy(&req_buf);
            assert!(req_str.starts_with(&format!("CONNECT {target_addr} HTTP/1.1")));
            assert!(req_str.contains("Proxy-Authorization: Basic dXNlcjpwYXNz"));

            let mut upstream = TcpStream::connect(target_addr).await.unwrap();
            client_sock
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client_sock, &mut upstream).await;
        });

        let conn = LiveWs::connect(
            21452505,
            WsOptions {
                address: format!("ws://{target_addr}/sub"),
                proxy: Some(format!("http://user:pass@{proxy_addr}")),
                use_system_proxy: false,
                ..WsOptions::default()
            },
        );
        let mut rx = conn.subscribe();

        let mut got_hb = false;
        for _ in 0..10 {
            let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            if matches!(ev, LiveEvent::Heartbeat(555)) {
                got_hb = true;
                break;
            }
        }
        assert!(got_hb);
        conn.close();
    }

    #[cfg(feature = "ws")]
    #[test]
    fn test_no_proxy_matching() {
        assert!(ws::is_no_proxy_match("127.0.0.1", "localhost,127.0.0.1"));
        assert!(ws::is_no_proxy_match("sub.example.com", ".example.com"));
        assert!(!ws::is_no_proxy_match(
            "broadcastlv.chat.bilibili.com",
            "localhost,127.0.0.1"
        ));
        assert!(ws::is_no_proxy_match("anything.com", "*"));
    }
}
