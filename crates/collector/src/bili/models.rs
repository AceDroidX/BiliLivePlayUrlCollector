use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use url::form_urlencoded;

#[derive(Debug, Clone, Deserialize)]
pub struct ApiResponse<T> {
    pub code: i64,
    #[serde(default)]
    pub message: String,
    pub data: Option<T>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RoomPlayInfoData {
    pub room_id: i64,
    #[serde(default)]
    pub short_id: i64,
    #[serde(default)]
    pub uid: i64,
    pub live_status: i64,
    pub live_time: i64,
    pub playurl_info: Option<PlayUrlInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlayUrlInfo {
    pub playurl: Option<PlayUrl>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlayUrl {
    #[serde(default)]
    pub stream: Vec<StreamItem>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StreamItem {
    pub protocol_name: String,
    #[serde(default)]
    pub format: Vec<FormatItem>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FormatItem {
    pub format_name: String,
    #[serde(default)]
    pub master_url: Option<String>,
    #[serde(default)]
    pub codec: Vec<CodecItem>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CodecItem {
    pub codec_name: String,
    pub current_qn: i64,
    #[serde(default)]
    pub accept_qn: Vec<i64>,
    pub base_url: String,
    #[serde(default)]
    pub url_info: Vec<UrlInfoItem>,
    pub session: Option<String>,
    pub media_info: Option<MediaInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UrlInfoItem {
    pub host: String,
    pub extra: String,
    #[serde(default)]
    pub stream_ttl: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MediaInfo {
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub realtime_avg_bw: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RoomBaseInfoData {
    #[serde(default)]
    pub by_room_ids: HashMap<String, RoomBaseInfoItem>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RoomBaseInfoItem {
    pub room_id: i64,
    pub uid: i64,
    pub live_status: i64,
    pub title: String,
    #[serde(default)]
    pub area_name: String,
    #[serde(default)]
    pub parent_area_name: String,
    #[serde(default)]
    pub uname: String,
    #[serde(default)]
    pub cover: String,
    #[serde(default)]
    pub live_id_str: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrichedUrlInfo {
    pub host: String,
    pub extra: String,
    pub stream_ttl: i64,
    pub cdn: Option<String>,
    pub expires: Option<i64>,
    pub full_url: String,
}

#[derive(Debug, Clone)]
pub struct ParsedStreamVariant {
    pub protocol_name: String,
    pub format_name: String,
    pub codec_name: String,
    pub current_qn: i64,
    pub accept_qn: Vec<i64>,
    pub suffix: String,
    pub is_origin: bool,
    pub normalized_path: String,
    pub stream_session: Option<String>,
    pub base_url: String,
    pub master_url: Option<String>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub realtime_avg_bw: Option<i64>,
    pub origin_bitrate: Option<i64>,
    pub expires_at: Option<i64>,
    pub url_infos: Vec<EnrichedUrlInfo>,
    pub primary_url: String,
}

/// Normalizes Bilibili `base_url` by stripping the transient `/live-bvc/<digits>/` prefix and trailing `?`.
/// Examples:
/// - `/live-bvc/207047/live_76last_Sn1hQzz_d5uxh.flv?` -> `live_76last_Sn1hQzz_d5uxh.flv`
/// - `/live-bvc/525072/live_76last_Sn1hQzz_d5uxh/index.m3u8?` -> `live_76last_Sn1hQzz_d5uxh/index.m3u8`
pub fn normalize_base_url(base_url: &str) -> String {
    let trimmed = base_url.trim_end_matches('?');
    let without_leading = trimmed.trim_start_matches('/');
    let parts: Vec<&str> = without_leading.split('/').collect();
    if parts.len() >= 3 && parts[0] == "live-bvc" && parts[1].chars().all(|c| c.is_ascii_digit()) {
        parts[2..].join("/")
    } else {
        without_leading.to_string()
    }
}

pub fn build_full_url(host: &str, base_url: &str, extra: &str) -> String {
    let extra_clean = extra.trim_start_matches('?');
    if extra_clean.is_empty() {
        format!("{host}{base_url}")
    } else if base_url.contains('?') {
        if base_url.ends_with('?') || base_url.ends_with('&') {
            format!("{host}{base_url}{extra_clean}")
        } else {
            format!("{host}{base_url}&{extra_clean}")
        }
    } else {
        format!("{host}{base_url}?{extra_clean}")
    }
}

fn parse_extra_params(extra: &str) -> HashMap<String, String> {
    form_urlencoded::parse(extra.trim_start_matches('?').as_bytes())
        .into_owned()
        .collect()
}

pub fn extract_stream_variants(data: &RoomPlayInfoData) -> Vec<ParsedStreamVariant> {
    let Some(streams) = data
        .playurl_info
        .as_ref()
        .and_then(|p| p.playurl.as_ref())
        .map(|p| &p.stream)
    else {
        return Vec::new();
    };

    let mut out = Vec::new();
    for stream in streams {
        for fmt in &stream.format {
            let master_url = fmt
                .master_url
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(String::from);

            for codec in &fmt.codec {
                let mut suffix = String::new();
                let mut origin_bitrate: Option<i64> = None;
                let mut min_expires: Option<i64> = None;
                let mut url_infos = Vec::with_capacity(codec.url_info.len());

                for u in &codec.url_info {
                    let params = parse_extra_params(&u.extra);
                    if suffix.is_empty()
                        && let Some(s) = params.get("suffix")
                    {
                        suffix = s.clone();
                    }
                    if origin_bitrate.is_none() {
                        origin_bitrate = params
                            .get("origin_bitrate")
                            .and_then(|v| v.parse::<i64>().ok());
                    }
                    let expires = params.get("expires").and_then(|v| v.parse::<i64>().ok());
                    if let Some(exp) = expires {
                        min_expires = Some(match min_expires {
                            Some(cur) => cur.min(exp),
                            None => exp,
                        });
                    }
                    let cdn = params.get("cdn").cloned();
                    let full_url = build_full_url(&u.host, &codec.base_url, &u.extra);
                    url_infos.push(EnrichedUrlInfo {
                        host: u.host.clone(),
                        extra: u.extra.clone(),
                        stream_ttl: u.stream_ttl,
                        cdn,
                        expires,
                        full_url,
                    });
                }

                let primary_url = url_infos
                    .first()
                    .map(|u| u.full_url.clone())
                    .unwrap_or_default();

                let is_origin = suffix == "origin";
                let normalized_path = normalize_base_url(&codec.base_url);

                out.push(ParsedStreamVariant {
                    protocol_name: stream.protocol_name.clone(),
                    format_name: fmt.format_name.clone(),
                    codec_name: codec.codec_name.clone(),
                    current_qn: codec.current_qn,
                    accept_qn: codec.accept_qn.clone(),
                    suffix,
                    is_origin,
                    normalized_path,
                    stream_session: codec.session.clone(),
                    base_url: codec.base_url.clone(),
                    master_url: master_url.clone(),
                    width: codec.media_info.as_ref().and_then(|m| m.width),
                    height: codec.media_info.as_ref().and_then(|m| m.height),
                    realtime_avg_bw: codec.media_info.as_ref().and_then(|m| m.realtime_avg_bw),
                    origin_bitrate,
                    expires_at: min_expires,
                    url_infos,
                    primary_url,
                });
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_backup_samples() {
        let offline_raw = include_str!("../../../../backup/未开播.json");
        let offline: ApiResponse<RoomPlayInfoData> = serde_json::from_str(offline_raw).unwrap();
        assert_eq!(offline.code, 0);
        let offline_data = offline.data.unwrap();
        assert_eq!(offline_data.live_status, 0);
        assert_eq!(offline_data.live_time, 0);
        assert!(extract_stream_variants(&offline_data).is_empty());

        let origin_raw = include_str!("../../../../backup/真原画.json");
        let origin: ApiResponse<RoomPlayInfoData> = serde_json::from_str(origin_raw).unwrap();
        let origin_data = origin.data.unwrap();
        assert_eq!(origin_data.live_status, 1);
        assert_eq!(origin_data.live_time, 1796563937);
        let origin_variants = extract_stream_variants(&origin_data);
        assert_eq!(origin_variants.len(), 3);
        assert!(origin_variants.iter().all(|v| v.is_origin));
        assert_eq!(origin_variants[0].suffix, "origin");
        assert_eq!(origin_variants[0].width, Some(2560));
        assert_eq!(origin_variants[0].height, Some(1440));
        assert_eq!(origin_variants[0].origin_bitrate, Some(9697));
        assert_eq!(
            origin_variants[0].normalized_path,
            "live_76last_Sn1hQzz_d5uxh.flv"
        );
        assert!(
            origin_variants[0]
                .primary_url
                .starts_with("https://cn-gddg-cu-01-41.bilivideo.com/live-bvc/207047/live_76last_Sn1hQzz_d5uxh.flv?expires=")
        );

        let degraded_raw = include_str!("../../../../backup/二压原画.json");
        let degraded: ApiResponse<RoomPlayInfoData> = serde_json::from_str(degraded_raw).unwrap();
        let degraded_data = degraded.data.unwrap();
        let degraded_variants = extract_stream_variants(&degraded_data);
        assert_eq!(degraded_variants.len(), 7);
        assert!(degraded_variants.iter().all(|v| !v.is_origin));
        assert_eq!(degraded_variants[0].suffix, "bluray");
        assert_eq!(
            degraded_variants[0].normalized_path,
            "live_76last_Sn1hQzz_d5uxh_bluray.flv"
        );

        let base_raw = include_str!("../../../../backup/getRoomBaseInfo.json");
        let base: ApiResponse<RoomBaseInfoData> = serde_json::from_str(base_raw).unwrap();
        let info = base
            .data
            .unwrap()
            .by_room_ids
            .get("21452505")
            .cloned()
            .unwrap();
        assert_eq!(info.title, "我铲我再铲");
        assert_eq!(info.uname, "七海Nana7mi");
        assert_eq!(info.area_name, "主机游戏");
    }
}
