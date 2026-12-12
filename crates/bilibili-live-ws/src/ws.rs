use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async_tls, connect_async};
use tracing::{debug, warn};
use url::Url;

use crate::connection::{
    Command, KeepLiveConnection, LiveConnection, build_auth_packet, wait_or_shutdown,
};
use crate::error::{Error, Result};
use crate::event::LiveEvent;
use crate::options::{KeepLiveOptions, WsOptions};
use crate::protocol::{Packet, decode_packet, encode_heartbeat};

pub struct LiveWs;

impl LiveWs {
    pub fn connect(room_id: u64, options: WsOptions) -> LiveConnection {
        let (tx, _) = broadcast::channel(options.live.channel_capacity.max(1));
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let online = Arc::new(AtomicU32::new(0));
        let live = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));

        let conn = LiveConnection {
            room_id,
            online: Arc::clone(&online),
            live: Arc::clone(&live),
            closed: Arc::clone(&closed),
            tx: tx.clone(),
            cmd_tx,
        };

        tokio::spawn(run_ws_connection(
            room_id, options, tx, cmd_rx, online, live, closed,
        ));

        conn
    }
}

async fn connect_ws_stream(options: &WsOptions) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    let mut req = options
        .address
        .as_str()
        .into_client_request()
        .map_err(Error::WebSocket)?;

    for (name, value) in &options.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| Error::InvalidHeader(format!("invalid header name '{name}': {e}")))?;
        let header_value = HeaderValue::from_str(value)
            .map_err(|e| Error::InvalidHeader(format!("invalid header value for '{name}': {e}")))?;
        req.headers_mut().insert(header_name, header_value);
    }

    let target_url = Url::parse(&options.address)
        .map_err(|e| Error::Proxy(format!("invalid ws url '{}': {e}", options.address)))?;

    let proxy_url = resolve_proxy_url(&target_url, options);
    if let Some(proxy_str) = proxy_url {
        let stream = establish_http_connect_tunnel(&proxy_str, &target_url).await?;
        let (ws_stream, _) = client_async_tls(req, stream)
            .await
            .map_err(Error::WebSocket)?;
        Ok(ws_stream)
    } else {
        let (ws_stream, _) = connect_async(req).await.map_err(Error::WebSocket)?;
        Ok(ws_stream)
    }
}

fn resolve_proxy_url(target_url: &Url, options: &WsOptions) -> Option<String> {
    if let Some(ref explicit) = options.proxy {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if !options.use_system_proxy {
        return None;
    }

    let host = target_url.host_str().unwrap_or("");
    if is_no_proxy_host(host) {
        return None;
    }

    let is_tls = target_url.scheme().eq_ignore_ascii_case("wss");
    let keys: &[&str] = if is_tls {
        &["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy"]
    } else {
        &["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]
    };

    for key in keys {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub(crate) fn is_no_proxy_host(host: &str) -> bool {
    let no_proxy = std::env::var("NO_PROXY")
        .or_else(|_| std::env::var("no_proxy"))
        .unwrap_or_default();
    is_no_proxy_match(host, &no_proxy)
}

pub(crate) fn is_no_proxy_match(host: &str, no_proxy: &str) -> bool {
    let host_lc = host.trim_matches(['[', ']']).to_ascii_lowercase();
    if host_lc.is_empty() {
        return false;
    }
    for entry in no_proxy.split(',') {
        let rule = entry.trim().to_ascii_lowercase();
        if rule.is_empty() {
            continue;
        }
        if rule == "*" {
            return true;
        }
        let rule_host = rule.split(':').next().unwrap_or(&rule);
        if let Some(suffix) = rule_host.strip_prefix('.') {
            if host_lc == suffix || host_lc.ends_with(&format!(".{suffix}")) {
                return true;
            }
        } else if host_lc == rule_host || host_lc.ends_with(&format!(".{rule_host}")) {
            return true;
        }
    }
    false
}

async fn establish_http_connect_tunnel(proxy_str: &str, target_url: &Url) -> Result<TcpStream> {
    let proxy_url = Url::parse(proxy_str)
        .map_err(|e| Error::Proxy(format!("invalid proxy url '{proxy_str}': {e}")))?;

    if !matches!(proxy_url.scheme(), "http" | "https") {
        return Err(Error::Proxy(format!(
            "unsupported proxy scheme '{}', only http CONNECT proxy is supported",
            proxy_url.scheme()
        )));
    }

    let proxy_host = proxy_url
        .host_str()
        .ok_or_else(|| Error::Proxy(format!("missing host in proxy url '{proxy_str}'")))?;
    let proxy_port = proxy_url.port_or_known_default().unwrap_or(8080);

    let target_host = target_url
        .host_str()
        .ok_or_else(|| Error::Proxy("missing host in ws target url".to_string()))?;
    let target_port = target_url.port_or_known_default().unwrap_or_else(|| {
        if target_url.scheme().eq_ignore_ascii_case("wss") {
            443
        } else {
            80
        }
    });

    let mut stream = TcpStream::connect((proxy_host, proxy_port))
        .await
        .map_err(|e| Error::Proxy(format!("failed to connect proxy {proxy_host}:{proxy_port}: {e}")))?;

    let mut connect_req = format!(
        "CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\nProxy-Connection: Keep-Alive\r\n"
    );

    if !proxy_url.username().is_empty() || proxy_url.password().is_some() {
        let creds = format!(
            "{}:{}",
            proxy_url.username(),
            proxy_url.password().unwrap_or("")
        );
        connect_req.push_str(&format!(
            "Proxy-Authorization: Basic {}\r\n",
            base64_encode(creds.as_bytes())
        ));
    }
    connect_req.push_str("\r\n");

    stream
        .write_all(connect_req.as_bytes())
        .await
        .map_err(|e| Error::Proxy(format!("failed to write CONNECT request: {e}")))?;

    // Read proxy HTTP response header up to \r\n\r\n (bounded to 8 KiB)
    let mut resp_buf = Vec::with_capacity(256);
    let mut byte = [0u8; 1];
    while resp_buf.len() < 8192 {
        let n = stream
            .read(&mut byte)
            .await
            .map_err(|e| Error::Proxy(format!("failed to read CONNECT response: {e}")))?;
        if n == 0 {
            return Err(Error::Proxy(
                "proxy closed connection before completing CONNECT".to_string(),
            ));
        }
        resp_buf.push(byte[0]);
        if resp_buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }

    let resp_text = String::from_utf8_lossy(&resp_buf);
    let status_line = resp_text.lines().next().unwrap_or("");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok());

    if status_code != Some(200) {
        return Err(Error::Proxy(format!(
            "proxy CONNECT rejected: {status_line}"
        )));
    }

    Ok(stream)
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;

        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

async fn run_ws_connection(
    room_id: u64,
    options: WsOptions,
    tx: broadcast::Sender<LiveEvent>,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    online: Arc<AtomicU32>,
    live: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
) {
    let ws_stream = match connect_ws_stream(&options).await {
        Ok(stream) => stream,
        Err(e) => {
            let _ = tx.send(LiveEvent::Error(format!("ws connect failed: {e}")));
            closed.store(true, Ordering::SeqCst);
            let _ = tx.send(LiveEvent::Close);
            return;
        }
    };

    let (mut writer, mut reader) = ws_stream.split();
    let _ = tx.send(LiveEvent::Open);

    let auth_bytes = match build_auth_packet(room_id, &options.live) {
        Ok(b) => b,
        Err(e) => {
            let _ = tx.send(LiveEvent::Error(format!("encode auth failed: {e}")));
            closed.store(true, Ordering::SeqCst);
            let _ = tx.send(LiveEvent::Close);
            return;
        }
    };

    if let Err(e) = writer.send(Message::Binary(auth_bytes.into())).await {
        let _ = tx.send(LiveEvent::Error(format!("ws send auth failed: {e}")));
        closed.store(true, Ordering::SeqCst);
        let _ = tx.send(LiveEvent::Close);
        return;
    }

    let hb_interval = options.live.heartbeat_interval;
    let mut next_heartbeat: Option<Instant> = None;

    loop {
        let hb_sleep = async {
            match next_heartbeat {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            _ = hb_sleep => {
                next_heartbeat = Some(Instant::now() + hb_interval);
                if let Err(e) = writer.send(Message::Binary(encode_heartbeat().into())).await {
                    let _ = tx.send(LiveEvent::Error(format!("ws send heartbeat failed: {e}")));
                    break;
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(Command::Heartbeat) => {
                        if let Err(e) = writer.send(Message::Binary(encode_heartbeat().into())).await {
                            let _ = tx.send(LiveEvent::Error(format!("ws send heartbeat failed: {e}")));
                            break;
                        }
                    }
                    Some(Command::Close) | None => {
                        let _ = writer.send(Message::Close(None)).await;
                        break;
                    }
                }
            }
            msg = reader.next() => {
                match msg {
                    Some(Ok(Message::Binary(data))) => {
                        match decode_packet(&data) {
                            Ok(packets) => {
                                for packet in packets {
                                    match packet {
                                        Packet::Welcome => {
                                            live.store(true, Ordering::Relaxed);
                                            let _ = tx.send(LiveEvent::Live);
                                            next_heartbeat = Some(Instant::now() + hb_interval);
                                            if let Err(e) = writer.send(Message::Binary(encode_heartbeat().into())).await {
                                                let _ = tx.send(LiveEvent::Error(format!("ws send initial heartbeat failed: {e}")));
                                                break;
                                            }
                                        }
                                        Packet::Heartbeat(pop) => {
                                            online.store(pop, Ordering::Relaxed);
                                            next_heartbeat = Some(Instant::now() + hb_interval);
                                            let _ = tx.send(LiveEvent::Heartbeat(pop));
                                        }
                                        Packet::Message(val) => {
                                            let _ = tx.send(LiveEvent::from_message(val));
                                        }
                                        Packet::Unknown { protocol, operation, .. } => {
                                            debug!(room_id, protocol, operation, "ignoring unknown ws packet");
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                warn!(room_id, error = %e, "failed to decode ws packet");
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = writer.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        break;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        let _ = tx.send(LiveEvent::Error(format!("ws read error: {e}")));
                        break;
                    }
                }
            }
        }
    }

    live.store(false, Ordering::Relaxed);
    closed.store(true, Ordering::SeqCst);
    let _ = tx.send(LiveEvent::Close);
}

pub type WsOptionsFuture = Pin<Box<dyn Future<Output = Result<WsOptions>> + Send>>;

pub struct KeepLiveWs;

impl KeepLiveWs {
    pub fn start(
        room_id: u64,
        options: WsOptions,
        keep_options: KeepLiveOptions,
    ) -> KeepLiveConnection {
        Self::start_with_provider(room_id, keep_options, move || {
            let opts = options.clone();
            Box::pin(async move { Ok(opts) })
        })
    }

    pub fn start_with_provider<F>(
        room_id: u64,
        keep_options: KeepLiveOptions,
        provider: F,
    ) -> KeepLiveConnection
    where
        F: Fn() -> WsOptionsFuture + Send + Sync + 'static,
    {
        let (tx, _) = broadcast::channel(keep_options.channel_capacity.max(1));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let online = Arc::new(AtomicU32::new(0));
        let connected = Arc::new(AtomicBool::new(false));

        let handle = KeepLiveConnection {
            room_id,
            online: Arc::clone(&online),
            connected: Arc::clone(&connected),
            tx: tx.clone(),
            shutdown_tx,
        };

        tokio::spawn(run_keep_live_ws(
            room_id,
            keep_options,
            Arc::new(provider),
            tx,
            shutdown_rx,
            online,
            connected,
        ));

        handle
    }
}

async fn run_keep_live_ws<F>(
    room_id: u64,
    keep_options: KeepLiveOptions,
    provider: Arc<F>,
    tx: broadcast::Sender<LiveEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
    online: Arc<AtomicU32>,
    connected: Arc<AtomicBool>,
) where
    F: Fn() -> WsOptionsFuture + Send + Sync + 'static,
{
    let mut backoff = keep_options.reconnect_interval;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let opts = tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = provider() => match res {
                Ok(o) => o,
                Err(e) => {
                    let _ = tx.send(LiveEvent::Error(format!("ws options provider failed: {e}")));
                    if wait_or_shutdown(&mut shutdown_rx, backoff).await {
                        break;
                    }
                    backoff = (backoff * 2).min(keep_options.max_reconnect_interval);
                    continue;
                }
            }
        };

        let conn = LiveWs::connect(room_id, opts);
        let mut rx = conn.subscribe();
        let mut deadline = Instant::now() + keep_options.heartbeat_timeout;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        conn.close();
                        connected.store(false, Ordering::Relaxed);
                        return;
                    }
                }
                _ = sleep_until(deadline) => {
                    conn.close();
                    connected.store(false, Ordering::Relaxed);
                    let _ = tx.send(LiveEvent::Timeout);
                    break;
                }
                ev = rx.recv() => {
                    match ev {
                        Ok(LiveEvent::Live) => {
                            connected.store(true, Ordering::Relaxed);
                            backoff = keep_options.reconnect_interval;
                            deadline = Instant::now() + keep_options.heartbeat_timeout;
                            let _ = tx.send(LiveEvent::Live);
                        }
                        Ok(LiveEvent::Heartbeat(pop)) => {
                            online.store(pop, Ordering::Relaxed);
                            deadline = Instant::now() + keep_options.heartbeat_timeout;
                            let _ = tx.send(LiveEvent::Heartbeat(pop));
                        }
                        Ok(LiveEvent::Close) | Err(broadcast::error::RecvError::Closed) => {
                            connected.store(false, Ordering::Relaxed);
                            let _ = tx.send(LiveEvent::Close);
                            break;
                        }
                        Ok(other) => {
                            let _ = tx.send(other);
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!(room_id, lagged = n, "ws event receiver lagged");
                        }
                    }
                }
            }
        }

        if *shutdown_rx.borrow() {
            break;
        }

        if wait_or_shutdown(&mut shutdown_rx, backoff).await {
            break;
        }
        backoff = (backoff * 2).min(keep_options.max_reconnect_interval);
    }

    connected.store(false, Ordering::Relaxed);
}
