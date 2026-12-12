use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use tracing::warn;

const DEFAULT_FALLBACK_COOKIE: &str = "buvid3=12345678-1234-1234-1234-123456789123infoc";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WsTransport {
    Ws,
    Tcp,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HttpConfig {
    #[serde(default = "default_http_bind")]
    pub bind: String,
    #[serde(default)]
    pub api_token: Option<String>,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind: default_http_bind(),
            api_token: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct FileConfig {
    #[serde(default = "default_database_url")]
    database_url: String,
    #[serde(default = "default_poll_interval_secs")]
    poll_interval_secs: u64,
    #[serde(default = "default_degraded_poll_interval_secs")]
    degraded_poll_interval_secs: u64,
    #[serde(default = "default_fallback_poll_interval_secs")]
    fallback_poll_interval_secs: u64,
    #[serde(default = "default_true")]
    save_raw_snapshots: bool,
    #[serde(default = "default_true")]
    use_system_proxy: bool,
    #[serde(default = "default_ws_transport")]
    ws_transport: WsTransport,
    #[serde(default)]
    rooms: Vec<i64>,
    #[serde(default)]
    http: HttpConfig,
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            database_url: default_database_url(),
            poll_interval_secs: default_poll_interval_secs(),
            degraded_poll_interval_secs: default_degraded_poll_interval_secs(),
            fallback_poll_interval_secs: default_fallback_poll_interval_secs(),
            save_raw_snapshots: true,
            use_system_proxy: true,
            ws_transport: default_ws_transport(),
            rooms: Vec::new(),
            http: HttpConfig::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub database_url: String,
    pub poll_interval_secs: u64,
    pub degraded_poll_interval_secs: u64,
    pub fallback_poll_interval_secs: u64,
    pub save_raw_snapshots: bool,
    pub use_system_proxy: bool,
    pub ws_transport: WsTransport,
    pub rooms: Vec<i64>,
    pub http: HttpConfig,
    pub cookie: String,
}

impl AppConfig {
    pub fn load() -> Result<Self> {
        load_dotenv_file(Path::new(".env"));

        let config_path =
            std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.toml".to_string());
        let mut cfg = if Path::new(&config_path).exists() {
            let content = std::fs::read_to_string(&config_path)
                .with_context(|| format!("failed to read config file: {config_path}"))?;
            toml::from_str::<FileConfig>(&content)
                .with_context(|| format!("failed to parse toml config: {config_path}"))?
        } else {
            FileConfig::default()
        };

        if let Ok(v) = std::env::var("DATABASE_URL")
            && !v.trim().is_empty()
        {
            cfg.database_url = v;
        }
        if let Ok(v) = std::env::var("POLL_INTERVAL_SECS")
            && !v.trim().is_empty()
        {
            cfg.poll_interval_secs = v.parse().context("invalid POLL_INTERVAL_SECS")?;
        }
        if let Ok(v) = std::env::var("DEGRADED_POLL_INTERVAL_SECS")
            && !v.trim().is_empty()
        {
            cfg.degraded_poll_interval_secs =
                v.parse().context("invalid DEGRADED_POLL_INTERVAL_SECS")?;
        }
        if let Ok(v) = std::env::var("FALLBACK_POLL_INTERVAL_SECS")
            && !v.trim().is_empty()
        {
            cfg.fallback_poll_interval_secs =
                v.parse().context("invalid FALLBACK_POLL_INTERVAL_SECS")?;
        }
        if let Ok(v) = std::env::var("SAVE_RAW_SNAPSHOTS")
            && !v.trim().is_empty()
        {
            cfg.save_raw_snapshots = parse_bool(&v)?;
        }
        if let Ok(v) = std::env::var("USE_SYSTEM_PROXY")
            && !v.trim().is_empty()
        {
            cfg.use_system_proxy = parse_bool(&v)?;
        }
        if let Ok(v) = std::env::var("WS_TRANSPORT")
            && !v.trim().is_empty()
        {
            cfg.ws_transport = match v.trim().to_ascii_lowercase().as_str() {
                "ws" | "websocket" => WsTransport::Ws,
                "tcp" => WsTransport::Tcp,
                other => bail!("invalid WS_TRANSPORT '{other}', expected 'ws' or 'tcp'"),
            };
        }
        if let Ok(v) = std::env::var("ROOMS")
            && !v.trim().is_empty()
        {
            cfg.rooms = v
                .split(',')
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().parse::<i64>())
                .collect::<std::result::Result<Vec<_>, _>>()
                .context("invalid ROOMS list")?;
        }
        if let Ok(v) = std::env::var("HTTP_BIND")
            && !v.trim().is_empty()
        {
            cfg.http.bind = v;
        }
        if let Ok(v) = std::env::var("API_TOKEN")
            && !v.trim().is_empty()
        {
            cfg.http.api_token = Some(v);
        }

        let cookie = std::env::var("cookie")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("COOKIE")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| {
                warn!("cookie/COOKIE env var not set; falling back to default buvid3");
                DEFAULT_FALLBACK_COOKIE.to_string()
            });

        if cfg.poll_interval_secs == 0 {
            bail!("poll_interval_secs must be >= 1");
        }
        if cfg.degraded_poll_interval_secs == 0 {
            bail!("degraded_poll_interval_secs must be >= 1");
        }

        // Deduplicate room IDs preserving order
        let mut unique_rooms = Vec::new();
        for r in cfg.rooms {
            if !unique_rooms.contains(&r) {
                unique_rooms.push(r);
            }
        }

        Ok(AppConfig {
            database_url: cfg.database_url,
            poll_interval_secs: cfg.poll_interval_secs,
            degraded_poll_interval_secs: cfg.degraded_poll_interval_secs,
            fallback_poll_interval_secs: cfg.fallback_poll_interval_secs,
            save_raw_snapshots: cfg.save_raw_snapshots,
            use_system_proxy: cfg.use_system_proxy,
            ws_transport: cfg.ws_transport,
            rooms: unique_rooms,
            http: cfg.http,
            cookie,
        })
    }
}

fn parse_bool(v: &str) -> Result<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => bail!("invalid boolean value: {other}"),
    }
}

fn default_database_url() -> String {
    "sqlite://data/collector.db".to_string()
}

fn default_poll_interval_secs() -> u64 {
    10
}

fn default_degraded_poll_interval_secs() -> u64 {
    60
}

fn default_fallback_poll_interval_secs() -> u64 {
    300
}

fn default_http_bind() -> String {
    "127.0.0.1:8080".to_string()
}

fn default_true() -> bool {
    true
}

fn default_ws_transport() -> WsTransport {
    WsTransport::Ws
}

/// Loads `.env` tolerating unquoted values containing spaces/semicolons (such as raw Cookie strings).
/// Existing process environment variables always take precedence.
fn load_dotenv_file(path: &Path) {
    if dotenvy::from_path(path).is_ok() {
        return;
    }
    let Ok(content) = std::fs::read_to_string(path) else {
        return;
    };
    for (k, v) in parse_dotenv_lenient(&content) {
        if std::env::var_os(&k).is_none() {
            // SAFETY: called at startup before spawning worker threads.
            unsafe {
                std::env::set_var(&k, &v);
            }
        }
    }
}

fn parse_dotenv_lenient(content: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() {
            continue;
        }
        let mut val = v.trim();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = &val[1..val.len() - 1];
        }
        out.push((key.to_string(), val.to_string()));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_dotenv_lenient_unquoted_cookie() {
        let content =
            "# comment\ncookie=buvid3=abc-123; SESSDATA=xyz; DedeUserID=42\nAPI_TOKEN=\"tok-1\"\n";
        let pairs = parse_dotenv_lenient(content);
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0].0, "cookie");
        assert_eq!(pairs[0].1, "buvid3=abc-123; SESSDATA=xyz; DedeUserID=42");
        assert_eq!(pairs[1].0, "API_TOKEN");
        assert_eq!(pairs[1].1, "tok-1");
    }
}
