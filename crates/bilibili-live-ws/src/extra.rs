use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use md5::{Digest, Md5};
use reqwest::header::HeaderMap;
use serde::Deserialize;
use tokio::sync::RwLock;

use crate::error::{Error, Result};

const MIXIN_KEY_ENC_TAB: [usize; 64] = [
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49, 33, 9, 42, 19, 29,
    28, 14, 39, 12, 38, 41, 13, 37, 48, 7, 16, 24, 55, 40, 61, 26, 17, 0, 1, 60, 51, 30, 4, 22, 25,
    54, 21, 56, 59, 6, 63, 57, 62, 11, 36, 20, 34, 44, 52,
];

const WBI_KEY_TTL: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone)]
pub struct WbiKeys {
    pub img_key: String,
    pub sub_key: String,
    pub fetched_at: Instant,
}

#[derive(Debug, Clone)]
pub struct WbiSigner {
    cache: Arc<RwLock<Option<WbiKeys>>>,
}

impl Default for WbiSigner {
    fn default() -> Self {
        Self::new()
    }
}

impl WbiSigner {
    pub fn new() -> Self {
        Self {
            cache: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn invalidate(&self) {
        let mut guard = self.cache.write().await;
        *guard = None;
    }

    pub async fn get_keys(&self, client: &reqwest::Client, headers: &HeaderMap) -> Result<WbiKeys> {
        {
            let guard = self.cache.read().await;
            if let Some(ref keys) = *guard
                && keys.fetched_at.elapsed() < WBI_KEY_TTL
            {
                return Ok(keys.clone());
            }
        }

        let mut guard = self.cache.write().await;
        if let Some(ref keys) = *guard
            && keys.fetched_at.elapsed() < WBI_KEY_TTL
        {
            return Ok(keys.clone());
        }

        let fresh = fetch_wbi_keys(client, headers).await?;
        *guard = Some(fresh.clone());
        Ok(fresh)
    }

    pub async fn sign_params(
        &self,
        client: &reqwest::Client,
        headers: &HeaderMap,
        params: &[(String, String)],
    ) -> Result<String> {
        let keys = self.get_keys(client, headers).await?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::Api {
                code: -1,
                message: format!("system clock before unix epoch: {e}"),
            })?
            .as_secs();
        Ok(enc_wbi(params, &keys.img_key, &keys.sub_key, now))
    }
}

#[derive(Debug, Deserialize)]
struct NavResponse {
    data: Option<NavData>,
}

#[derive(Debug, Deserialize)]
struct NavData {
    wbi_img: Option<WbiImg>,
}

#[derive(Debug, Deserialize)]
struct WbiImg {
    img_url: String,
    sub_url: String,
}

async fn fetch_wbi_keys(client: &reqwest::Client, headers: &HeaderMap) -> Result<WbiKeys> {
    let resp: NavResponse = client
        .get("https://api.bilibili.com/x/web-interface/nav")
        .headers(headers.clone())
        .send()
        .await?
        .json()
        .await?;

    let wbi_img = resp.data.and_then(|d| d.wbi_img).ok_or_else(|| Error::Api {
        code: -1,
        message: "missing data.wbi_img in nav response".to_string(),
    })?;

    let img_key = extract_key_from_url(&wbi_img.img_url)?;
    let sub_key = extract_key_from_url(&wbi_img.sub_url)?;

    Ok(WbiKeys {
        img_key,
        sub_key,
        fetched_at: Instant::now(),
    })
}

pub fn extract_key_from_url(url: &str) -> Result<String> {
    let file = url.rsplit('/').next().unwrap_or(url);
    let stem = file.split('.').next().unwrap_or("");
    if stem.is_empty() {
        return Err(Error::Api {
            code: -1,
            message: format!("failed to extract wbi key from url: {url}"),
        });
    }
    Ok(stem.to_string())
}

pub fn get_mixin_key(orig: &str) -> String {
    let bytes = orig.as_bytes();
    MIXIN_KEY_ENC_TAB
        .iter()
        .filter_map(|&idx| bytes.get(idx).map(|&b| b as char))
        .take(32)
        .collect()
}

pub fn enc_wbi(params: &[(String, String)], img_key: &str, sub_key: &str, wts: u64) -> String {
    let mixin_key = get_mixin_key(&format!("{img_key}{sub_key}"));

    let mut map: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in params {
        map.insert(k.clone(), v.clone());
    }
    map.insert("wts".to_string(), wts.to_string());

    let query = map
        .into_iter()
        .map(|(k, v)| {
            let filtered: String = v
                .chars()
                .filter(|c| !matches!(c, '!' | '\'' | '(' | ')' | '*'))
                .collect();
            format!(
                "{}={}",
                encode_uri_component(&k),
                encode_uri_component(&filtered)
            )
        })
        .collect::<Vec<_>>()
        .join("&");

    let mut hasher = Md5::new();
    hasher.update(query.as_bytes());
    hasher.update(mixin_key.as_bytes());
    let w_rid = hex::encode(hasher.finalize());

    format!("{query}&w_rid={w_rid}")
}

/// Matches JavaScript's `encodeURIComponent` behavior.
pub fn encode_uri_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            )
        {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(hex_upper(b >> 4));
            out.push(hex_upper(b & 0x0F));
        }
    }
    out
}

fn hex_upper(n: u8) -> char {
    match n {
        0..=9 => (b'0' + n) as char,
        10..=15 => (b'A' + (n - 10)) as char,
        _ => unreachable!(),
    }
}

pub fn extract_cookie_value(cookie: &str, key: &str) -> Option<String> {
    for part in cookie.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim() == key
        {
            let val = v.trim();
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

#[derive(Debug, Clone, Deserialize)]
pub struct DanmuHost {
    pub host: String,
    pub port: u16,
    pub wss_port: u16,
    pub ws_port: u16,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DanmuInfoData {
    pub group: Option<String>,
    pub business_id: Option<i64>,
    pub refresh_row_factor: Option<f64>,
    pub refresh_rate: Option<i64>,
    pub max_delay: Option<i64>,
    pub token: String,
    pub host_list: Vec<DanmuHost>,
}

#[derive(Debug, Clone)]
pub struct DanmuConf {
    pub key: String,
    pub host: String,
    pub port: u16,
    pub wss_port: u16,
    pub address: String,
    pub raw: DanmuInfoData,
}

#[derive(Debug, Deserialize)]
struct ApiResponse<T> {
    code: i64,
    #[serde(default)]
    message: String,
    data: Option<T>,
}

#[derive(Debug, Deserialize)]
struct RoomInitData {
    room_id: u64,
}

pub async fn get_conf(room_id: u64) -> Result<DanmuConf> {
    let client = reqwest::Client::new();
    get_conf_with_client(&client, room_id).await
}

pub async fn get_conf_with_client(client: &reqwest::Client, room_id: u64) -> Result<DanmuConf> {
    let url = format!(
        "https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo?id={room_id}&type=0"
    );
    let resp: ApiResponse<DanmuInfoData> = client.get(&url).send().await?.json().await?;
    parse_danmu_conf(resp)
}

/// Fetches `getDanmuInfo` with WBI signing and custom headers (e.g. Cookie, User-Agent, Referer).
/// Automatically refreshes WBI keys and retries once if Bilibili responds with `-352` or `-403`.
pub async fn get_conf_with_wbi(
    client: &reqwest::Client,
    headers: &HeaderMap,
    wbi: &WbiSigner,
    room_id: u64,
) -> Result<DanmuConf> {
    let params = vec![
        ("id".to_string(), room_id.to_string()),
        ("type".to_string(), "0".to_string()),
        ("web_location".to_string(), "0.0".to_string()),
    ];

    for attempt in 0..2 {
        let query = wbi.sign_params(client, headers, &params).await?;
        let url = format!(
            "https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo?{query}"
        );
        let resp: ApiResponse<DanmuInfoData> = client
            .get(&url)
            .headers(headers.clone())
            .send()
            .await?
            .json()
            .await?;

        if (resp.code == -352 || resp.code == -403) && attempt == 0 {
            wbi.invalidate().await;
            continue;
        }
        return parse_danmu_conf(resp);
    }

    unreachable!()
}

fn parse_danmu_conf(resp: ApiResponse<DanmuInfoData>) -> Result<DanmuConf> {
    if resp.code != 0 {
        return Err(Error::Api {
            code: resp.code,
            message: resp.message,
        });
    }
    let data = resp.data.ok_or_else(|| Error::Api {
        code: resp.code,
        message: "missing data in getDanmuInfo".to_string(),
    })?;
    let first_host = data.host_list.first().ok_or_else(|| Error::Api {
        code: resp.code,
        message: "empty host_list in getDanmuInfo".to_string(),
    })?;

    let address = format!("wss://{}/sub", first_host.host);
    Ok(DanmuConf {
        key: data.token.clone(),
        host: first_host.host.clone(),
        port: first_host.port,
        wss_port: first_host.wss_port,
        address,
        raw: data,
    })
}

pub async fn get_room_id(short_id: u64) -> Result<u64> {
    let client = reqwest::Client::new();
    get_room_id_with_client(&client, short_id).await
}

pub async fn get_room_id_with_client(client: &reqwest::Client, short_id: u64) -> Result<u64> {
    let url = format!("https://api.live.bilibili.com/room/v1/Room/mobileRoomInit?id={short_id}");
    let resp: ApiResponse<RoomInitData> = client.get(&url).send().await?.json().await?;
    if resp.code != 0 {
        return Err(Error::Api {
            code: resp.code,
            message: resp.message,
        });
    }
    let data = resp.data.ok_or_else(|| Error::Api {
        code: resp.code,
        message: "missing data in mobileRoomInit".to_string(),
    })?;
    Ok(data.room_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wbi_signing_matches_reference() {
        let img_key = "7cd084941338484aae1ad9425b84077c";
        let sub_key = "4932caff0ff746eab6f01bf08b70ac45";
        let mixin = get_mixin_key(&format!("{img_key}{sub_key}"));
        assert_eq!(mixin, "ea1db124af3c7062474693fa704f4ff8");

        let params = vec![
            ("room_id".into(), "21452505".into()),
            ("protocol".into(), "0,1".into()),
            ("format".into(), "0,1,2".into()),
            ("codec".into(), "0,1,2".into()),
            ("qn".into(), "25000".into()),
            ("platform".into(), "web".into()),
            ("bad".into(), "a!'()*b".into()),
        ];

        let signed = enc_wbi(&params, img_key, sub_key, 1700000000);
        assert!(signed.contains("bad=ab"));
        assert!(signed.contains("protocol=0%2C1"));
        assert!(signed.contains("format=0%2C1%2C2"));
        assert!(signed.contains("codec=0%2C1%2C2"));
        assert!(signed.contains("wts=1700000000&w_rid="));

        let bad_pos = signed.find("bad=").unwrap();
        let codec_pos = signed.find("codec=").unwrap();
        let format_pos = signed.find("format=").unwrap();
        let platform_pos = signed.find("platform=").unwrap();
        let protocol_pos = signed.find("protocol=").unwrap();
        let qn_pos = signed.find("qn=").unwrap();
        let room_pos = signed.find("room_id=").unwrap();
        let wts_pos = signed.find("wts=").unwrap();
        assert!(bad_pos < codec_pos);
        assert!(codec_pos < format_pos);
        assert!(format_pos < platform_pos);
        assert!(platform_pos < protocol_pos);
        assert!(protocol_pos < qn_pos);
        assert!(qn_pos < room_pos);
        assert!(room_pos < wts_pos);
    }

    #[test]
    fn test_extract_cookie_value() {
        let cookie = "buvid3=abc-123infoc; SESSDATA=secret; DedeUserID=39373763";
        assert_eq!(
            extract_cookie_value(cookie, "buvid3").as_deref(),
            Some("abc-123infoc")
        );
        assert_eq!(
            extract_cookie_value(cookie, "DedeUserID").as_deref(),
            Some("39373763")
        );
        assert_eq!(extract_cookie_value(cookie, "missing"), None);
    }
}
