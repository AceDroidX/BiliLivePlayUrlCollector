use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use reqwest::header::{HeaderMap, HeaderValue, REFERER, USER_AGENT};
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::bili::DEFAULT_USER_AGENT;
use crate::db::StreamVariantView;

const PROBE_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_PLAYLIST_BYTES: usize = 64 * 1024;
const MAX_FLV_HEAD_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_PROBES: usize = 8;

#[derive(Debug, Clone, Serialize)]
pub struct StreamProbeResult {
    pub stream_id: i64,
    pub ok: bool,
    pub http_status: Option<u16>,
    pub ttfb_ms: u64,
    pub probe_kind: String,
    pub edge_pts_ms: Option<i64>,
    pub approx_delay_ms: Option<i64>,
    pub relative_to_origin_ms: Option<i64>,
    pub segment_duration_ms: Option<i64>,
    pub playlist_buffer_ms: Option<i64>,
    pub server_hint: Option<String>,
    pub error: Option<String>,
    pub probed_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionProbeResponse {
    pub session_id: i64,
    pub live_time: i64,
    pub probed_at: i64,
    pub results: Vec<StreamProbeResult>,
}

#[derive(Clone)]
pub struct StreamProber {
    http: reqwest::Client,
    headers: HeaderMap,
}

impl StreamProber {
    pub fn new(use_system_proxy: bool) -> Result<Self> {
        let mut builder = reqwest::Client::builder().timeout(PROBE_TIMEOUT);
        if !use_system_proxy {
            builder = builder.no_proxy();
        }
        let http = builder.build().context("failed to build probe client")?;

        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_USER_AGENT));
        headers.insert(
            REFERER,
            HeaderValue::from_static("https://live.bilibili.com/"),
        );

        Ok(Self { http, headers })
    }

    pub async fn probe_session(
        &self,
        session_id: i64,
        live_time: i64,
        streams: &[StreamVariantView],
    ) -> SessionProbeResponse {
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_PROBES));
        let mut handles = Vec::with_capacity(streams.len());

        for stream in streams {
            let prober = self.clone();
            let stream_cloned = stream.clone();
            let sem_c = Arc::clone(&sem);
            handles.push(tokio::spawn(async move {
                let _permit = sem_c.acquire().await;
                let is_origin = stream_cloned.is_origin;
                let format_name = stream_cloned.format_name.clone();
                let res = prober.probe_one(&stream_cloned, live_time).await;
                (res, is_origin, format_name)
            }));
        }

        let mut items = Vec::with_capacity(handles.len());
        for handle in handles {
            if let Ok(item) = handle.await {
                items.push(item);
            }
        }

        // Find best origin baseline (prefer fmp4 origin since it has ms-level source PTS)
        let origin_baseline_delay = items
            .iter()
            .filter(|(r, is_origin, fmt)| {
                *is_origin && fmt == "fmp4" && r.ok && r.approx_delay_ms.is_some()
            })
            .filter_map(|(r, _, _)| r.approx_delay_ms)
            .min()
            .or_else(|| {
                items
                    .iter()
                    .filter(|(r, is_origin, _)| *is_origin && r.ok && r.edge_pts_ms.is_some())
                    .filter_map(|(r, _, _)| r.approx_delay_ms)
                    .min()
            });

        let mut results = Vec::with_capacity(items.len());
        for (mut res, _, _) in items {
            if let (Some(base), Some(cur)) = (origin_baseline_delay, res.approx_delay_ms)
                && res.edge_pts_ms.is_some()
            {
                res.relative_to_origin_ms = Some(cur - base);
            }
            results.push(res);
        }

        SessionProbeResponse {
            session_id,
            live_time,
            probed_at: unix_now_secs(),
            results,
        }
    }

    pub async fn probe_one(&self, stream: &StreamVariantView, live_time: i64) -> StreamProbeResult {
        let probed_at = unix_now_secs();
        let probe_kind = stream.format_name.clone();

        if stream.primary_url.is_empty() {
            return StreamProbeResult {
                stream_id: stream.id,
                ok: false,
                http_status: None,
                ttfb_ms: 0,
                probe_kind,
                edge_pts_ms: None,
                approx_delay_ms: None,
                relative_to_origin_ms: None,
                segment_duration_ms: None,
                playlist_buffer_ms: None,
                server_hint: None,
                error: Some("empty primary_url".to_string()),
                probed_at,
            };
        }

        let started = Instant::now();
        let resp = match self
            .http
            .get(&stream.primary_url)
            .headers(self.headers.clone())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return StreamProbeResult {
                    stream_id: stream.id,
                    ok: false,
                    http_status: None,
                    ttfb_ms: started.elapsed().as_millis() as u64,
                    probe_kind,
                    edge_pts_ms: None,
                    approx_delay_ms: None,
                    relative_to_origin_ms: None,
                    segment_duration_ms: None,
                    playlist_buffer_ms: None,
                    server_hint: None,
                    error: Some(e.to_string()),
                    probed_at,
                };
            }
        };

        let ttfb_ms = started.elapsed().as_millis() as u64;
        let t1_ms = unix_now_ms();
        let status = resp.status().as_u16();
        let date_ms = resp
            .headers()
            .get("date")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_http_date_to_unix_ms);

        if !resp.status().is_success() {
            return StreamProbeResult {
                stream_id: stream.id,
                ok: false,
                http_status: Some(status),
                ttfb_ms,
                probe_kind,
                edge_pts_ms: None,
                approx_delay_ms: None,
                relative_to_origin_ms: None,
                segment_duration_ms: None,
                playlist_buffer_ms: None,
                server_hint: None,
                error: Some(format!("HTTP {status}")),
                probed_at,
            };
        }

        let max_bytes = if stream.format_name == "flv" {
            MAX_FLV_HEAD_BYTES
        } else {
            MAX_PLAYLIST_BYTES
        };

        let body = match read_up_to(resp, max_bytes).await {
            Ok(b) => b,
            Err(e) => {
                return StreamProbeResult {
                    stream_id: stream.id,
                    ok: false,
                    http_status: Some(status),
                    ttfb_ms,
                    probe_kind,
                    edge_pts_ms: None,
                    approx_delay_ms: None,
                    relative_to_origin_ms: None,
                    segment_duration_ms: None,
                    playlist_buffer_ms: None,
                    server_hint: None,
                    error: Some(format!("read failed: {e}")),
                    probed_at,
                };
            }
        };

        let mut result = StreamProbeResult {
            stream_id: stream.id,
            ok: true,
            http_status: Some(status),
            ttfb_ms,
            probe_kind: probe_kind.clone(),
            edge_pts_ms: None,
            approx_delay_ms: None,
            relative_to_origin_ms: None,
            segment_duration_ms: None,
            playlist_buffer_ms: None,
            server_hint: None,
            error: None,
            probed_at,
        };

        match stream.format_name.as_str() {
            "fmp4" => {
                let text = String::from_utf8_lossy(&body);
                let parsed = parse_fmp4_m3u8(&text);
                result.edge_pts_ms = parsed.edge_pts_ms;
                result.segment_duration_ms = parsed.last_segment_ms;
                result.playlist_buffer_ms = parsed.total_buffer_ms;
                if let Some(edge_ms) = parsed.edge_pts_ms
                    && live_time > 0
                {
                    let elapsed_ms = t1_ms - live_time * 1000;
                    result.approx_delay_ms = Some(elapsed_ms - edge_ms);
                }
            }
            "ts" => {
                let text = String::from_utf8_lossy(&body);
                let parsed = parse_ts_m3u8(&text);
                result.segment_duration_ms = parsed.last_segment_ms;
                result.playlist_buffer_ms = parsed.total_buffer_ms;
                if let Some(last_pdt_ms) = parsed.last_pdt_ms {
                    let ref_ms = date_ms.unwrap_or(t1_ms);
                    result.approx_delay_ms = Some(ref_ms - last_pdt_ms);
                }
            }
            "flv" => {
                let parsed = parse_flv_head(&body);
                result.server_hint = parsed.server_hint;
                if let Some(pts_ms) = parsed.media_pts_ms {
                    result.edge_pts_ms = Some(pts_ms);
                    if live_time > 0 {
                        let elapsed_ms = t1_ms - live_time * 1000;
                        result.approx_delay_ms = Some(elapsed_ms - pts_ms);
                    }
                }
            }
            _ => {}
        }

        result
    }
}

async fn read_up_to(mut resp: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(limit.min(16 * 1024));
    while buf.len() < limit {
        match resp.chunk().await? {
            Some(chunk) => {
                let remain = limit - buf.len();
                let take = chunk.len().min(remain);
                buf.extend_from_slice(&chunk[..take]);
                if take < chunk.len() {
                    break;
                }
            }
            None => break,
        }
    }
    Ok(buf)
}

#[derive(Debug, Default)]
struct Fmp4M3u8Metrics {
    edge_pts_ms: Option<i64>,
    last_segment_ms: Option<i64>,
    total_buffer_ms: Option<i64>,
}

fn parse_fmp4_m3u8(text: &str) -> Fmp4M3u8Metrics {
    let mut last_aux_ms: Option<i64> = None;
    let mut last_seg_ms: Option<i64> = None;
    let mut total_buf_ms: i64 = 0;
    let mut seg_count = 0usize;

    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("#EXT-BILI-AUX:") {
            if let Some(hex_ts) = rest.split('|').next()
                && let Ok(ms) = i64::from_str_radix(hex_ts.trim(), 16)
            {
                last_aux_ms = Some(ms);
            }
        } else if let Some(rest) = trimmed.strip_prefix("#EXTINF:")
            && let Some(dur_str) = rest.split(',').next()
            && let Ok(secs) = dur_str.trim().parse::<f64>()
        {
            let ms = (secs * 1000.0).round() as i64;
            last_seg_ms = Some(ms);
            total_buf_ms += ms;
            seg_count += 1;
        }
    }

    let edge_pts_ms = last_aux_ms.map(|aux| aux + last_seg_ms.unwrap_or(0));
    Fmp4M3u8Metrics {
        edge_pts_ms,
        last_segment_ms: last_seg_ms,
        total_buffer_ms: (seg_count > 0).then_some(total_buf_ms),
    }
}

#[derive(Debug, Default)]
struct TsM3u8Metrics {
    last_pdt_ms: Option<i64>,
    last_segment_ms: Option<i64>,
    total_buffer_ms: Option<i64>,
}

fn parse_ts_m3u8(text: &str) -> TsM3u8Metrics {
    let mut last_pdt_ms: Option<i64> = None;
    let mut last_seg_ms: Option<i64> = None;
    let mut total_buf_ms: i64 = 0;
    let mut seg_count = 0usize;

    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("#EXT-X-PROGRAM-DATE-TIME:") {
            if let Some(ms) = parse_iso8601_to_unix_ms(rest.trim()) {
                last_pdt_ms = Some(ms);
            }
        } else if let Some(rest) = trimmed.strip_prefix("#EXTINF:")
            && let Some(dur_str) = rest.split(',').next()
            && let Ok(secs) = dur_str.trim().parse::<f64>()
        {
            let ms = (secs * 1000.0).round() as i64;
            last_seg_ms = Some(ms);
            total_buf_ms += ms;
            seg_count += 1;
        }
    }

    TsM3u8Metrics {
        last_pdt_ms,
        last_segment_ms: last_seg_ms,
        total_buffer_ms: (seg_count > 0).then_some(total_buf_ms),
    }
}

#[derive(Debug, Default)]
struct FlvHeadMetrics {
    media_pts_ms: Option<i64>,
    server_hint: Option<String>,
}

fn parse_flv_head(data: &[u8]) -> FlvHeadMetrics {
    let mut out = FlvHeadMetrics::default();
    if data.len() < 13 || &data[..3] != b"FLV" {
        return out;
    }

    let mut off = 13usize; // 9B FLV header + 4B PreviousTagSize0
    while off + 11 <= data.len() {
        let tag_type = data[off];
        let data_size = ((data[off + 1] as usize) << 16)
            | ((data[off + 2] as usize) << 8)
            | data[off + 3] as usize;
        let ts = ((data[off + 4] as u32) << 16)
            | ((data[off + 5] as u32) << 8)
            | (data[off + 6] as u32)
            | ((data[off + 7] as u32) << 24);

        let payload_start = off + 11;
        let payload_end = payload_start.saturating_add(data_size).min(data.len());
        if tag_type == 18 && out.server_hint.is_none() {
            let meta = String::from_utf8_lossy(&data[payload_start..payload_end]);
            if meta.contains("BSRS") {
                out.server_hint = Some("BSRS".to_string());
            } else if meta.contains("TLSS") {
                out.server_hint = Some("TLSS".to_string());
            }
        } else if (tag_type == 8 || tag_type == 9) && ts > 1000 && out.media_pts_ms.is_none() {
            out.media_pts_ms = Some(ts as i64);
        }

        if out.media_pts_ms.is_some() && out.server_hint.is_some() {
            break;
        }

        let next = payload_start.saturating_add(data_size).saturating_add(4);
        if next <= off || next > data.len() {
            break;
        }
        off = next;
    }

    out
}

/// Parses ISO-8601 timestamps such as `2026-12-12T18:20:20+08:00` or `2026-12-12T10:20:20.500Z`.
fn parse_iso8601_to_unix_ms(s: &str) -> Option<i64> {
    if s.len() < 19 {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: i64 = s.get(5..7)?.parse().ok()?;
    let day: i64 = s.get(8..10)?.parse().ok()?;
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let min: i64 = s.get(14..16)?.parse().ok()?;
    let sec: i64 = s.get(17..19)?.parse().ok()?;

    let mut rest = s.get(19..)?;
    let mut frac_ms: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(|b| b.is_ascii_digit()).count();
        let digits = &after_dot[..digits_len];
        if !digits.is_empty() {
            let mut padded = digits.chars().take(3).collect::<String>();
            while padded.len() < 3 {
                padded.push('0');
            }
            frac_ms = padded.parse().ok()?;
        }
        rest = &after_dot[digits_len..];
    }

    let tz_offset_secs: i64 = if rest.is_empty() || rest == "Z" || rest == "z" {
        0
    } else {
        let sign = match rest.as_bytes().first()? {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        let tz = &rest[1..];
        let (th, tm) = if let Some((h, m)) = tz.split_once(':') {
            (h.parse::<i64>().ok()?, m.parse::<i64>().ok()?)
        } else if tz.len() == 4 {
            (tz[0..2].parse::<i64>().ok()?, tz[2..4].parse::<i64>().ok()?)
        } else {
            return None;
        };
        sign * (th * 3600 + tm * 60)
    };

    let days = days_from_civil(year, month, day)?;
    let total_secs = days * 86400 + hour * 3600 + min * 60 + sec - tz_offset_secs;
    Some(total_secs * 1000 + frac_ms)
}

/// Parses RFC 7231 HTTP `Date` headers like `Sat, 12 Dec 2026 10:20:23 GMT`.
fn parse_http_date_to_unix_ms(s: &str) -> Option<i64> {
    let parts: Vec<&str> = s.split_whitespace().collect();
    if parts.len() < 5 {
        return None;
    }
    let day: i64 = parts[1].parse().ok()?;
    let month: i64 = match parts[2] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[3].parse().ok()?;
    let hms: Vec<&str> = parts[4].split(':').collect();
    if hms.len() != 3 {
        return None;
    }
    let hour: i64 = hms[0].parse().ok()?;
    let min: i64 = hms[1].parse().ok()?;
    let sec: i64 = hms[2].parse().ok()?;
    let days = days_from_civil(year, month, day)?;
    Some((days * 86400 + hour * 3600 + min * 60 + sec) * 1000)
}

/// Howard Hinnant's civil-from-days inverse algorithm (days since 1970-01-01).
fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146097 + doe - 719468)
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn unix_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_fmp4_m3u8() {
        let m3u8 = "\
#EXTM3U
#EXT-X-VERSION:7
#EXT-BILI-AUX:159dfb|K|143496|924e9eb6
#EXTINF:1.00,143496|924e9eb6
429874299.m4s
#EXT-BILI-AUX:15b219|N|14c8a2|dd464e78
#EXTINF:1.00,14c8a2|dd464e78
429874305.m4s
";
        let m = parse_fmp4_m3u8(m3u8);
        assert_eq!(m.edge_pts_ms, Some(0x15b219 + 1000));
        assert_eq!(m.last_segment_ms, Some(1000));
        assert_eq!(m.total_buffer_ms, Some(2000));
    }

    #[test]
    fn test_parse_ts_m3u8_and_dates() {
        let m3u8 = "\
#EXTM3U
#EXT-X-PROGRAM-DATE-TIME:2026-12-12T18:20:16+08:00
#EXTINF:4.167, no desc
seg1.ts
#EXT-X-PROGRAM-DATE-TIME:2026-12-12T18:20:20+08:00
#EXTINF:4.167, no desc
seg2.ts
";
        let m = parse_ts_m3u8(m3u8);
        let http_ms = parse_http_date_to_unix_ms("Sat, 12 Dec 2026 10:20:23 GMT").unwrap();
        assert_eq!(http_ms - m.last_pdt_ms.unwrap(), 3000);
        assert_eq!(m.last_segment_ms, Some(4167));
        assert_eq!(m.total_buffer_ms, Some(8334));
    }

    #[test]
    fn test_parse_flv_head_tlss_and_bsrs() {
        // Synthetic FLV header + script tag ("TLSS") + video tag with ts=1_416_633ms
        let mut buf = Vec::new();
        buf.extend_from_slice(b"FLV\x01\x05\x00\x00\x00\x09\x00\x00\x00\x00");
        // Tag 18 (script): payload = b"TLSS/2.0.0" (10 bytes)
        buf.push(18);
        buf.extend_from_slice(&[0, 0, 10]);
        buf.extend_from_slice(&[0, 0, 0, 0]);
        buf.extend_from_slice(&[0, 0, 0]);
        buf.extend_from_slice(b"TLSS/2.0.0");
        buf.extend_from_slice(&21u32.to_be_bytes());
        // Tag 9 (video): ts = 1416633 (0x00159db9)
        let ts: u32 = 1_416_633;
        buf.push(9);
        buf.extend_from_slice(&[0, 0, 2]);
        buf.push(((ts >> 16) & 0xFF) as u8);
        buf.push(((ts >> 8) & 0xFF) as u8);
        buf.push((ts & 0xFF) as u8);
        buf.push(((ts >> 24) & 0xFF) as u8);
        buf.extend_from_slice(&[0, 0, 0]);
        buf.extend_from_slice(&[0x17, 0x01]);
        buf.extend_from_slice(&13u32.to_be_bytes());

        let m = parse_flv_head(&buf);
        assert_eq!(m.server_hint.as_deref(), Some("TLSS"));
        assert_eq!(m.media_pts_ms, Some(1_416_633));
    }
}
