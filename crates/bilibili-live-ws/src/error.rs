use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid packet: {0}")]
    InvalidPacket(String),

    #[error("decompression error: {0}")]
    Decompress(String),

    #[error("compression recursion depth exceeded")]
    RecursionLimit,

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[cfg(feature = "ws")]
    #[error("websocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),

    #[cfg(feature = "ws")]
    #[error("proxy error: {0}")]
    Proxy(String),

    #[cfg(feature = "ws")]
    #[error("invalid header: {0}")]
    InvalidHeader(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[cfg(feature = "extra")]
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("bilibili api error (code={code}): {message}")]
    Api { code: i64, message: String },

    #[error("connection closed")]
    Closed,
}

pub type Result<T> = std::result::Result<T, Error>;
