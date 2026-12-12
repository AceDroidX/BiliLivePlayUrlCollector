use std::time::Duration;

use serde_json::Value;

use crate::connection::DEFAULT_EVENT_CHANNEL_CAPACITY;

pub const DEFAULT_WS_ADDRESS: &str = "wss://broadcastlv.chat.bilibili.com/sub";
pub const DEFAULT_TCP_HOST: &str = "broadcastlv.chat.bilibili.com";
pub const DEFAULT_TCP_PORT: u16 = 2243;

#[derive(Debug, Clone)]
pub struct LiveOptions {
    pub protover: u16,
    pub key: Option<String>,
    pub auth_body: Option<Value>,
    pub uid: u64,
    pub buvid: Option<String>,
    pub heartbeat_interval: Duration,
    pub channel_capacity: usize,
}

impl Default for LiveOptions {
    fn default() -> Self {
        Self {
            protover: 3,
            key: None,
            auth_body: None,
            uid: 0,
            buvid: None,
            heartbeat_interval: Duration::from_secs(30),
            channel_capacity: DEFAULT_EVENT_CHANNEL_CAPACITY,
        }
    }
}

#[cfg(feature = "ws")]
#[derive(Debug, Clone)]
pub struct WsOptions {
    pub address: String,
    pub live: LiveOptions,
    /// Custom HTTP headers sent during the WebSocket upgrade handshake (e.g. `User-Agent`, `Origin`).
    pub headers: Vec<(String, String)>,
    /// Explicit HTTP proxy URL (e.g. `http://127.0.0.1:7890`). Overrides `use_system_proxy` when set.
    pub proxy: Option<String>,
    /// Whether to honor `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY` environment variables when `proxy` is `None`.
    pub use_system_proxy: bool,
}

#[cfg(feature = "ws")]
impl Default for WsOptions {
    fn default() -> Self {
        Self {
            address: DEFAULT_WS_ADDRESS.to_string(),
            live: LiveOptions::default(),
            headers: Vec::new(),
            proxy: None,
            use_system_proxy: true,
        }
    }
}

#[cfg(feature = "tcp")]
#[derive(Debug, Clone)]
pub struct TcpOptions {
    pub host: String,
    pub port: u16,
    pub live: LiveOptions,
}

#[cfg(feature = "tcp")]
impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            host: DEFAULT_TCP_HOST.to_string(),
            port: DEFAULT_TCP_PORT,
            live: LiveOptions::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct KeepLiveOptions {
    pub reconnect_interval: Duration,
    pub max_reconnect_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub channel_capacity: usize,
}

impl Default for KeepLiveOptions {
    fn default() -> Self {
        Self {
            reconnect_interval: Duration::from_secs(5),
            max_reconnect_interval: Duration::from_secs(60),
            heartbeat_timeout: Duration::from_secs(45),
            channel_capacity: DEFAULT_EVENT_CHANNEL_CAPACITY,
        }
    }
}
