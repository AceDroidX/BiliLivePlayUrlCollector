use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, warn};

use crate::connection::{
    Command, EVENT_CHANNEL_CAPACITY, KeepLiveConnection, LiveConnection, build_auth_packet,
};
use crate::error::Result;
use crate::event::LiveEvent;
use crate::options::{KeepLiveOptions, TcpOptions};
use crate::protocol::{HEADER_LEN, Packet, decode_packet, encode_heartbeat};
use crate::ws::wait_or_shutdown;

pub struct LiveTcp;

impl LiveTcp {
    pub fn connect(room_id: u64, options: TcpOptions) -> LiveConnection {
        let (tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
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

        tokio::spawn(run_tcp_connection(
            room_id, options, tx, cmd_rx, online, live, closed,
        ));

        conn
    }
}

async fn run_tcp_connection(
    room_id: u64,
    options: TcpOptions,
    tx: broadcast::Sender<LiveEvent>,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    online: Arc<AtomicU32>,
    live: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
) {
    let addr = format!("{}:{}", options.host, options.port);
    let stream = match TcpStream::connect(&addr).await {
        Ok(s) => s,
        Err(e) => {
            let _ = tx.send(LiveEvent::Error(format!("tcp connect failed ({addr}): {e}")));
            closed.store(true, Ordering::SeqCst);
            let _ = tx.send(LiveEvent::Close);
            return;
        }
    };

    let (mut reader, mut writer) = stream.into_split();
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

    if let Err(e) = writer.write_all(&auth_bytes).await {
        let _ = tx.send(LiveEvent::Error(format!("tcp write auth failed: {e}")));
        closed.store(true, Ordering::SeqCst);
        let _ = tx.send(LiveEvent::Close);
        return;
    }

    let hb_interval = options.live.heartbeat_interval;
    let mut next_heartbeat: Option<Instant> = None;
    let mut read_buf = [0u8; 8192];
    let mut acc: Vec<u8> = Vec::with_capacity(16384);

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
                if let Err(e) = writer.write_all(&encode_heartbeat()).await {
                    let _ = tx.send(LiveEvent::Error(format!("tcp write heartbeat failed: {e}")));
                    break;
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(Command::Heartbeat) => {
                        if let Err(e) = writer.write_all(&encode_heartbeat()).await {
                            let _ = tx.send(LiveEvent::Error(format!("tcp write heartbeat failed: {e}")));
                            break;
                        }
                    }
                    Some(Command::Close) | None => {
                        let _ = writer.shutdown().await;
                        break;
                    }
                }
            }
            res = reader.read(&mut read_buf) => {
                match res {
                    Ok(0) => break,
                    Ok(n) => {
                        acc.extend_from_slice(&read_buf[..n]);
                        let mut write_failed = false;

                        while acc.len() >= 4 {
                            let frame_len = u32::from_be_bytes([acc[0], acc[1], acc[2], acc[3]]) as usize;
                            if frame_len < HEADER_LEN {
                                let _ = tx.send(LiveEvent::Error(format!("invalid tcp frame length: {frame_len}")));
                                write_failed = true;
                                break;
                            }
                            if acc.len() < frame_len {
                                break;
                            }

                            let frame: Vec<u8> = acc.drain(..frame_len).collect();
                            match decode_packet(&frame) {
                                Ok(packets) => {
                                    for packet in packets {
                                        match packet {
                                            Packet::Welcome => {
                                                live.store(true, Ordering::Relaxed);
                                                let _ = tx.send(LiveEvent::Live);
                                                next_heartbeat = Some(Instant::now() + hb_interval);
                                                if let Err(e) = writer.write_all(&encode_heartbeat()).await {
                                                    let _ = tx.send(LiveEvent::Error(format!("tcp write initial heartbeat failed: {e}")));
                                                    write_failed = true;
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
                                                debug!(room_id, protocol, operation, "ignoring unknown tcp packet");
                                            }
                                        }
                                    }
                                }
                                Err(e) => {
                                    warn!(room_id, error = %e, "failed to decode tcp packet");
                                }
                            }

                            if write_failed {
                                break;
                            }
                        }

                        if write_failed {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(LiveEvent::Error(format!("tcp read error: {e}")));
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

pub type TcpOptionsFuture = Pin<Box<dyn Future<Output = Result<TcpOptions>> + Send>>;

pub struct KeepLiveTcp;

impl KeepLiveTcp {
    pub fn start(
        room_id: u64,
        options: TcpOptions,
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
        F: Fn() -> TcpOptionsFuture + Send + Sync + 'static,
    {
        let (tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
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

        tokio::spawn(run_keep_live_tcp(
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

async fn run_keep_live_tcp<F>(
    room_id: u64,
    keep_options: KeepLiveOptions,
    provider: Arc<F>,
    tx: broadcast::Sender<LiveEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
    online: Arc<AtomicU32>,
    connected: Arc<AtomicBool>,
) where
    F: Fn() -> TcpOptionsFuture + Send + Sync + 'static,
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
                    let _ = tx.send(LiveEvent::Error(format!("tcp options provider failed: {e}")));
                    if wait_or_shutdown(&mut shutdown_rx, backoff).await {
                        break;
                    }
                    backoff = (backoff * 2).min(keep_options.max_reconnect_interval);
                    continue;
                }
            }
        };

        let conn = LiveTcp::connect(room_id, opts);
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
                            warn!(room_id, lagged = n, "tcp event receiver lagged");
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
