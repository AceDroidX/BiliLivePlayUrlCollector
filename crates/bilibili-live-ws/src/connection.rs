use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use tokio::sync::{broadcast, mpsc, watch};

use crate::error::{Error, Result};
use crate::event::LiveEvent;
#[cfg(any(feature = "ws", feature = "tcp"))]
use crate::options::LiveOptions;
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
    duration: std::time::Duration,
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
