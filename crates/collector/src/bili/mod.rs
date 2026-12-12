pub mod models;

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bilibili_live_ws::{DanmuConf, WbiSigner, extract_cookie_value, get_conf_with_wbi};
use reqwest::header::{COOKIE, HeaderMap, HeaderValue, REFERER, USER_AGENT};
use tokio::sync::Mutex;
use tracing::warn;

use self::models::{ApiResponse, RoomBaseInfoData, RoomBaseInfoItem, RoomPlayInfoData};

pub const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36";
const DANMU_INFO_MIN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct BiliClient {
    http: reqwest::Client,
    headers: HeaderMap,
    wbi: WbiSigner,
    uid: u64,
    buvid: Option<String>,
    /// Global serialized queue guard ensuring at least 1s between `getDanmuInfo` requests.
    danmu_info_gate: Arc<Mutex<Option<Instant>>>,
}

impl BiliClient {
    pub fn new(cookie: &str, use_system_proxy: bool) -> Result<Self> {
        let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(15));
        if !use_system_proxy {
            builder = builder.no_proxy();
        }
        let http = builder.build().context("failed to build reqwest client")?;

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_USER_AGENT));
        headers.insert(
            REFERER,
            HeaderValue::from_static("https://live.bilibili.com/"),
        );
        headers.insert(
            COOKIE,
            HeaderValue::from_str(cookie).context("invalid cookie header value")?,
        );

        let uid = extract_cookie_value(cookie, "DedeUserID")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let buvid = extract_cookie_value(cookie, "buvid3");

        Ok(Self {
            http,
            headers,
            wbi: WbiSigner::new(),
            uid,
            buvid,
            danmu_info_gate: Arc::new(Mutex::new(None)),
        })
    }

    pub fn uid(&self) -> u64 {
        self.uid
    }

    pub fn buvid(&self) -> Option<&str> {
        self.buvid.as_deref()
    }

    pub async fn get_room_play_info(&self, room_id: i64) -> Result<(RoomPlayInfoData, String)> {
        let params = vec![
            ("room_id".to_string(), room_id.to_string()),
            ("protocol".to_string(), "0,1".to_string()),
            ("format".to_string(), "0,1,2".to_string()),
            ("codec".to_string(), "0,1,2".to_string()),
            ("qn".to_string(), "25000".to_string()),
            ("platform".to_string(), "web".to_string()),
            ("ptype".to_string(), "8".to_string()),
            ("dolby".to_string(), "5".to_string()),
            ("panorama".to_string(), "1".to_string()),
            ("eotf".to_string(), "0,1,2".to_string()),
            ("supported_drms".to_string(), "0,1,2,3".to_string()),
            ("req_reason".to_string(), "1".to_string()),
            ("web_location".to_string(), "0.0".to_string()),
        ];

        for attempt in 0..2 {
            let query = self
                .wbi
                .sign_params(&self.http, &self.headers, &params)
                .await
                .context("failed to sign getRoomPlayInfo params")?;
            let url = format!(
                "https://api.live.bilibili.com/xlive/web-room/v2/index/getRoomPlayInfo?{query}"
            );
            let raw_text = self
                .http
                .get(&url)
                .headers(self.headers.clone())
                .send()
                .await
                .context("getRoomPlayInfo request failed")?
                .text()
                .await
                .context("failed to read getRoomPlayInfo body")?;

            let parsed: ApiResponse<RoomPlayInfoData> =
                serde_json::from_str(&raw_text).context("failed to parse getRoomPlayInfo json")?;

            if parsed.code == 0 {
                let data = parsed
                    .data
                    .context("missing data in getRoomPlayInfo response")?;
                return Ok((data, raw_text));
            }

            if (parsed.code == -352 || parsed.code == -403) && attempt == 0 {
                warn!(
                    room_id,
                    code = parsed.code,
                    "getRoomPlayInfo wbi/risk error, refreshing wbi keys and retrying once"
                );
                self.wbi.invalidate().await;
                continue;
            }

            bail!(
                "getRoomPlayInfo api error (code={}): {}",
                parsed.code,
                parsed.message
            );
        }

        unreachable!()
    }

    pub async fn get_room_base_info(&self, room_id: i64) -> Result<Option<RoomBaseInfoItem>> {
        let url = format!(
            "https://api.live.bilibili.com/xlive/web-room/v1/index/getRoomBaseInfo?req_biz=web_room_componet&room_ids={room_id}"
        );
        let parsed: ApiResponse<RoomBaseInfoData> = self
            .http
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .context("getRoomBaseInfo request failed")?
            .json()
            .await
            .context("failed to parse getRoomBaseInfo json")?;

        if parsed.code != 0 {
            bail!(
                "getRoomBaseInfo api error (code={}): {}",
                parsed.code,
                parsed.message
            );
        }

        Ok(parsed
            .data
            .and_then(|d| d.by_room_ids.get(&room_id.to_string()).cloned()))
    }

    /// WBI-signed `getDanmuInfo` serialized through a global 1s rate-limit gate.
    pub async fn get_danmu_info(&self, room_id: i64) -> Result<DanmuConf> {
        let mut last_call = self.danmu_info_gate.lock().await;
        if let Some(prev) = *last_call {
            let elapsed = prev.elapsed();
            if elapsed < DANMU_INFO_MIN_INTERVAL {
                tokio::time::sleep(DANMU_INFO_MIN_INTERVAL - elapsed).await;
            }
        }

        let res = get_conf_with_wbi(&self.http, &self.headers, &self.wbi, room_id as u64)
            .await
            .context("getDanmuInfo failed");
        *last_call = Some(Instant::now());
        res
    }
}
