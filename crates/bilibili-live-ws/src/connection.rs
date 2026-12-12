#[cfg(any(feature = "ws", feature = "tcp"))]
use std::future::Future;
#[cfg(any(feature = "ws", feature = "tcp"))]
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
#[cfg(any(feature = "ws", feature = "tcp"))]
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, watch};
#[cfg(any(feature = "ws", feature = "tcp"))]
use tokio::time::{Instant, sleep_until};
#[cfg(any(feature = "ws", feature = "tcp"))]
use tracing::warn;

use crate::error::{Error, Result};
use crate::event::LiveEvent;
#[cfg(any(feature = "ws", feature = "tcp"))]
use crate::options::{KeepLiveOptions, LiveOptions};
#[cfg(any(feature = "ws", feature = "tcp"))]
use crate::protocol::{AuthBody, encode_join, encode_join_value};

pub const DEFAULT_EVENT_CHANNEL_CAPACITY: usize = 1024;

#[derive(Debug)]
pub(crate) enum Command {
    Heartbeat,
    Close,
}

#[derive(Debug, Clone)]
pub struct LiveConnection {
    pub(crate) room_id: u64,
    pub(crate) online: Arc<AtomicU32>,
    pub(crate) live: Arc<AtomicBool>,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) tx: broadcast::Sender<LiveEvent>,
    pub(crate) cmd_tx: mpsc::UnboundedSender<Command>,
}

impl LiveConnection {
    pub fn room_id(&self) -> u64 {
        self.room_id
    }

    pub fn online(&self) -> u32 {
        self.online.load(Ordering::Relaxed)
    }

    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::Relaxed)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.tx.subscribe()
    }

    pub fn heartbeat(&self) -> Result<()> {
        self.cmd_tx
            .send(Command::Heartbeat)
            .map_err(|_| Error::Closed)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let _ = self.cmd_tx.send(Command::Close);
    }
}

#[derive(Debug, Clone)]
pub struct KeepLiveConnection {
    pub(crate) room_id: u64,
    pub(crate) online: Arc<AtomicU32>,
    pub(crate) connected: Arc<AtomicBool>,
    pub(crate) tx: broadcast::Sender<LiveEvent>,
    pub(crate) shutdown_tx: watch::Sender<bool>,
}

impl KeepLiveConnection {
    pub fn room_id(&self) -> u64 {
        self.room_id
    }

    pub fn online(&self) -> u32 {
        self.online.load(Ordering::Relaxed)
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.tx.subscribe()
    }

    pub fn close(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

#[cfg(any(feature = "ws", feature = "tcp"))]
pub(crate) async fn wait_or_shutdown(
    shutdown_rx: &mut watch::Receiver<bool>,
    duration: Duration,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(duration) => false,
        _ = shutdown_rx.changed() => *shutdown_rx.borrow(),
    }
}

#[cfg(any(feature = "ws", feature = "tcp"))]
pub(crate) fn build_auth_packet(room_id: u64, opts: &LiveOptions) -> Result<Vec<u8>> {
    if let Some(ref custom) = opts.auth_body {
        encode_join_value(custom)
    } else {
        let auth = AuthBody::new(
            room_id,
            opts.uid,
            opts.protover,
            opts.key.clone(),
            opts.buvid.clone(),
        );
        encode_join(&auth)
    }
}

#[cfg(any(feature = "ws", feature = "tcp"))]
pub(crate) fn spawn_keep_live<O, F, C>(
    room_id: u64,
    transport_name: &'static str,
    keep_options: KeepLiveOptions,
    provider: F,
    connector: C,
) -> KeepLiveConnection
where
    O: Send + 'static,
    F: Fn() -> Pin<Box<dyn Future<Output = Result<O>> + Send>> + Send + Sync + 'static,
    C: Fn(u64, O) -> LiveConnection + Send + Sync + 'static,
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

    tokio::spawn(run_keep_live(
        room_id,
        transport_name,
        keep_options,
        Arc::new(provider),
        Arc::new(connector),
        tx,
        shutdown_rx,
        online,
        connected,
    ));

    handle
}

#[cfg(any(feature = "ws", feature = "tcp"))]
#[allow(clippy::too_many_arguments)]
async fn run_keep_live<O, F, C>(
    room_id: u64,
    transport_name: &'static str,
    keep_options: KeepLiveOptions,
    provider: Arc<F>,
    connector: Arc<C>,
    tx: broadcast::Sender<LiveEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
    online: Arc<AtomicU32>,
    connected: Arc<AtomicBool>,
) where
    O: Send + 'static,
    F: Fn() -> Pin<Box<dyn Future<Output = Result<O>> + Send>> + Send + Sync + 'static,
    C: Fn(u64, O) -> LiveConnection + Send + Sync + 'static,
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
                    let _ = tx.send(LiveEvent::Error(format!(
                        "{transport_name} options provider failed: {e}"
                    )));
                    if wait_or_shutdown(&mut shutdown_rx, backoff).await {
                        break;
                    }
                    backoff = (backoff * 2).min(keep_options.max_reconnect_interval);
                    continue;
                }
            }
        };

        let conn = connector(room_id, opts);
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
                            warn!(room_id, transport = transport_name, lagged = n, "event receiver lagged");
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
