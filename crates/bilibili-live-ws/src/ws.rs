use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, warn};

use crate::connection::{
    Command, EVENT_CHANNEL_CAPACITY, KeepLiveConnection, LiveConnection, build_auth_packet,
};
use crate::error::Result;
use crate::event::LiveEvent;
use crate::options::{KeepLiveOptions, WsOptions};
use crate::protocol::{Packet, decode_packet, encode_heartbeat};

pub struct LiveWs;

impl LiveWs {
    pub fn connect(room_id: u64, options: WsOptions) -> LiveConnection {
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

        tokio::spawn(run_ws_connection(
            room_id, options, tx, cmd_rx, online, live, closed,
        ));

        conn
    }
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
    let ws_stream = match connect_async(&options.address).await {
        Ok((stream, _)) => stream,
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

pub(crate) async fn wait_or_shutdown(
    shutdown_rx: &mut watch::Receiver<bool>,
    duration: Duration,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(duration) => false,
        _ = shutdown_rx.changed() => *shutdown_rx.borrow(),
    }
}
