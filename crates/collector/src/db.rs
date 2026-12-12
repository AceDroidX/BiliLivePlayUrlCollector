use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result};
use serde::Serialize;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{FromRow, QueryBuilder, Sqlite, SqlitePool};

use crate::bili::models::{EnrichedUrlInfo, ParsedStreamVariant, RoomBaseInfoItem};

#[derive(Clone)]
pub struct Database {
    pool: SqlitePool,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct LiveSessionRow {
    pub id: i64,
    pub room_id: i64,
    pub live_time: i64,
    pub uid: Option<i64>,
    pub uname: Option<String>,
    pub title: Option<String>,
    pub area_name: Option<String>,
    pub parent_area_name: Option<String>,
    pub cover: Option<String>,
    pub live_id_str: Option<String>,
    pub first_seen_at: i64,
    pub last_seen_at: i64,
    pub ended_at: Option<i64>,
}

#[derive(Debug, Clone, FromRow)]
struct StreamVariantDbRow {
    id: i64,
    session_id: i64,
    protocol_name: String,
    format_name: String,
    codec_name: String,
    current_qn: i64,
    accept_qn_json: String,
    suffix: String,
    is_origin: i64,
    normalized_path: String,
    stream_session: Option<String>,
    base_url: String,
    master_url: Option<String>,
    width: Option<i64>,
    height: Option<i64>,
    realtime_avg_bw: Option<i64>,
    origin_bitrate: Option<i64>,
    expires_at: Option<i64>,
    url_info_json: String,
    primary_url: String,
    first_seen_at: i64,
    last_seen_at: i64,
    seen_count: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamVariantView {
    pub id: i64,
    pub session_id: i64,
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
    pub url_info: Vec<EnrichedUrlInfo>,
    pub primary_url: String,
    pub first_seen_at: i64,
    pub last_seen_at: i64,
    pub seen_count: i64,
}

impl From<StreamVariantDbRow> for StreamVariantView {
    fn from(r: StreamVariantDbRow) -> Self {
        Self {
            id: r.id,
            session_id: r.session_id,
            protocol_name: r.protocol_name,
            format_name: r.format_name,
            codec_name: r.codec_name,
            current_qn: r.current_qn,
            accept_qn: serde_json::from_str(&r.accept_qn_json).unwrap_or_default(),
            suffix: r.suffix,
            is_origin: r.is_origin != 0,
            normalized_path: r.normalized_path,
            stream_session: r.stream_session,
            base_url: r.base_url,
            master_url: r.master_url,
            width: r.width,
            height: r.height,
            realtime_avg_bw: r.realtime_avg_bw,
            origin_bitrate: r.origin_bitrate,
            expires_at: r.expires_at,
            url_info: serde_json::from_str(&r.url_info_json).unwrap_or_default(),
            primary_url: r.primary_url,
            first_seen_at: r.first_seen_at,
            last_seen_at: r.last_seen_at,
            seen_count: r.seen_count,
        }
    }
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct RawSnapshotRow {
    pub id: i64,
    pub session_id: i64,
    pub room_id: i64,
    pub reason: String,
    pub captured_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_json: Option<String>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct RoomEventRow {
    pub id: i64,
    pub room_id: i64,
    pub session_id: Option<i64>,
    pub event_type: String,
    pub title: Option<String>,
    pub area_name: Option<String>,
    pub parent_area_name: Option<String>,
    pub received_at: i64,
    pub payload_json: String,
}

#[derive(Debug, Default, Clone)]
pub struct StreamFilter {
    pub is_origin: Option<bool>,
    pub protocol: Option<String>,
    pub format: Option<String>,
    pub codec: Option<String>,
    pub suffix: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewRoomEvent<'a> {
    pub room_id: i64,
    pub session_id: Option<i64>,
    pub event_type: &'a str,
    pub title: Option<&'a str>,
    pub area_name: Option<&'a str>,
    pub parent_area_name: Option<&'a str>,
    pub received_at: i64,
    pub payload_json: &'a str,
}

impl Database {
    pub async fn connect(database_url: &str) -> Result<Self> {
        ensure_sqlite_parent_dir(database_url)?;

        let options = SqliteConnectOptions::from_str(database_url)
            .with_context(|| format!("invalid sqlite database url: {database_url}"))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));

        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await
            .context("failed to connect to sqlite")?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to run sqlite migrations")?;

        Ok(Self { pool })
    }

    pub async fn upsert_live_session(
        &self,
        room_id: i64,
        live_time: i64,
        uid: i64,
        now: i64,
    ) -> Result<(LiveSessionRow, bool)> {
        let existing: Option<LiveSessionRow> =
            sqlx::query_as("SELECT * FROM live_sessions WHERE room_id = ? AND live_time = ?")
                .bind(room_id)
                .bind(live_time)
                .fetch_optional(&self.pool)
                .await?;

        if let Some(mut row) = existing {
            sqlx::query("UPDATE live_sessions SET last_seen_at = ?, ended_at = NULL WHERE id = ?")
                .bind(now)
                .bind(row.id)
                .execute(&self.pool)
                .await?;
            row.last_seen_at = now;
            row.ended_at = None;
            return Ok((row, false));
        }

        let res = sqlx::query(
            "INSERT INTO live_sessions (room_id, live_time, uid, first_seen_at, last_seen_at)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(room_id)
        .bind(live_time)
        .bind(uid)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;

        let id = res.last_insert_rowid();
        let row: LiveSessionRow = sqlx::query_as("SELECT * FROM live_sessions WHERE id = ?")
            .bind(id)
            .fetch_one(&self.pool)
            .await?;

        Ok((row, true))
    }

    pub async fn update_session_base_info(
        &self,
        session_id: i64,
        info: &RoomBaseInfoItem,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE live_sessions
             SET uid = ?, uname = ?, title = ?, area_name = ?, parent_area_name = ?, cover = ?, live_id_str = ?
             WHERE id = ?",
        )
        .bind(info.uid)
        .bind(&info.uname)
        .bind(&info.title)
        .bind(&info.area_name)
        .bind(&info.parent_area_name)
        .bind(&info.cover)
        .bind(&info.live_id_str)
        .bind(session_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn update_session_room_change(
        &self,
        session_id: i64,
        title: Option<&str>,
        area_name: Option<&str>,
        parent_area_name: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE live_sessions
             SET title = COALESCE(?, title),
                 area_name = COALESCE(?, area_name),
                 parent_area_name = COALESCE(?, parent_area_name)
             WHERE id = ?",
        )
        .bind(title)
        .bind(area_name)
        .bind(parent_area_name)
        .bind(session_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_session_ended(&self, session_id: i64, ended_at: i64) -> Result<()> {
        sqlx::query("UPDATE live_sessions SET ended_at = COALESCE(ended_at, ?) WHERE id = ?")
            .bind(ended_at)
            .bind(session_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Returns `true` if a new stream variant row was inserted, `false` if an existing variant was updated.
    pub async fn upsert_stream_variant(
        &self,
        session_id: i64,
        v: &ParsedStreamVariant,
        now: i64,
    ) -> Result<bool> {
        let accept_qn_json = serde_json::to_string(&v.accept_qn)?;
        let url_info_json = serde_json::to_string(&v.url_infos)?;
        let is_origin_int = if v.is_origin { 1i64 } else { 0i64 };

        let existing_id: Option<(i64,)> = sqlx::query_as(
            "SELECT id FROM stream_variants
             WHERE session_id = ? AND protocol_name = ? AND format_name = ? AND codec_name = ?
               AND current_qn = ? AND suffix = ? AND normalized_path = ?",
        )
        .bind(session_id)
        .bind(&v.protocol_name)
        .bind(&v.format_name)
        .bind(&v.codec_name)
        .bind(v.current_qn)
        .bind(&v.suffix)
        .bind(&v.normalized_path)
        .fetch_optional(&self.pool)
        .await?;

        if let Some((id,)) = existing_id {
            sqlx::query(
                "UPDATE stream_variants
                 SET accept_qn_json = ?, stream_session = ?, base_url = ?, master_url = ?,
                     width = ?, height = ?, realtime_avg_bw = ?, origin_bitrate = ?,
                     expires_at = ?, url_info_json = ?, primary_url = ?,
                     last_seen_at = ?, seen_count = seen_count + 1
                 WHERE id = ?",
            )
            .bind(&accept_qn_json)
            .bind(&v.stream_session)
            .bind(&v.base_url)
            .bind(&v.master_url)
            .bind(v.width)
            .bind(v.height)
            .bind(v.realtime_avg_bw)
            .bind(v.origin_bitrate)
            .bind(v.expires_at)
            .bind(&url_info_json)
            .bind(&v.primary_url)
            .bind(now)
            .bind(id)
            .execute(&self.pool)
            .await?;
            return Ok(false);
        }

        sqlx::query(
            "INSERT INTO stream_variants (
                session_id, protocol_name, format_name, codec_name, current_qn, accept_qn_json,
                suffix, is_origin, normalized_path, stream_session, base_url, master_url,
                width, height, realtime_avg_bw, origin_bitrate, expires_at,
                url_info_json, primary_url, first_seen_at, last_seen_at, seen_count
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)",
        )
        .bind(session_id)
        .bind(&v.protocol_name)
        .bind(&v.format_name)
        .bind(&v.codec_name)
        .bind(v.current_qn)
        .bind(&accept_qn_json)
        .bind(&v.suffix)
        .bind(is_origin_int)
        .bind(&v.normalized_path)
        .bind(&v.stream_session)
        .bind(&v.base_url)
        .bind(&v.master_url)
        .bind(v.width)
        .bind(v.height)
        .bind(v.realtime_avg_bw)
        .bind(v.origin_bitrate)
        .bind(v.expires_at)
        .bind(&url_info_json)
        .bind(&v.primary_url)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;

        Ok(true)
    }

    pub async fn insert_raw_snapshot(
        &self,
        session_id: i64,
        room_id: i64,
        reason: &str,
        captured_at: i64,
        payload_json: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO raw_snapshots (session_id, room_id, reason, captured_at, payload_json)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(session_id)
        .bind(room_id)
        .bind(reason)
        .bind(captured_at)
        .bind(payload_json)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn insert_room_event(&self, ev: &NewRoomEvent<'_>) -> Result<()> {
        sqlx::query(
            "INSERT INTO room_events (
                room_id, session_id, event_type, title, area_name, parent_area_name, received_at, payload_json
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(ev.room_id)
        .bind(ev.session_id)
        .bind(ev.event_type)
        .bind(ev.title)
        .bind(ev.area_name)
        .bind(ev.parent_area_name)
        .bind(ev.received_at)
        .bind(ev.payload_json)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_latest_session(&self, room_id: i64) -> Result<Option<LiveSessionRow>> {
        let row: Option<LiveSessionRow> = sqlx::query_as(
            "SELECT * FROM live_sessions WHERE room_id = ? ORDER BY live_time DESC LIMIT 1",
        )
        .bind(room_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn get_session_by_id(&self, session_id: i64) -> Result<Option<LiveSessionRow>> {
        let row: Option<LiveSessionRow> =
            sqlx::query_as("SELECT * FROM live_sessions WHERE id = ?")
                .bind(session_id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row)
    }

    pub async fn list_sessions(
        &self,
        room_id: Option<i64>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<LiveSessionRow>> {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new("SELECT * FROM live_sessions");
        if let Some(rid) = room_id {
            qb.push(" WHERE room_id = ").push_bind(rid);
        }
        qb.push(" ORDER BY live_time DESC LIMIT ")
            .push_bind(limit)
            .push(" OFFSET ")
            .push_bind(offset);

        let rows = qb
            .build_query_as::<LiveSessionRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows)
    }

    pub async fn get_stream_variant_by_id(
        &self,
        stream_id: i64,
    ) -> Result<Option<StreamVariantView>> {
        let row: Option<StreamVariantDbRow> =
            sqlx::query_as("SELECT * FROM stream_variants WHERE id = ?")
                .bind(stream_id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(StreamVariantView::from))
    }

    pub async fn list_stream_variants(
        &self,
        session_id: i64,
        filter: &StreamFilter,
    ) -> Result<Vec<StreamVariantView>> {
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("SELECT * FROM stream_variants WHERE session_id = ");
        qb.push_bind(session_id);

        if let Some(origin) = filter.is_origin {
            qb.push(" AND is_origin = ")
                .push_bind(if origin { 1i64 } else { 0i64 });
        }
        if let Some(ref proto) = filter.protocol {
            qb.push(" AND protocol_name = ").push_bind(proto);
        }
        if let Some(ref fmt) = filter.format {
            qb.push(" AND format_name = ").push_bind(fmt);
        }
        if let Some(ref codec) = filter.codec {
            qb.push(" AND codec_name = ").push_bind(codec);
        }
        if let Some(ref suffix) = filter.suffix {
            qb.push(" AND suffix = ").push_bind(suffix);
        }
        qb.push(" ORDER BY is_origin DESC, first_seen_at ASC, id ASC");

        let rows = qb
            .build_query_as::<StreamVariantDbRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(StreamVariantView::from).collect())
    }

    pub async fn list_raw_snapshots(
        &self,
        session_id: i64,
        include_payload: bool,
    ) -> Result<Vec<RawSnapshotRow>> {
        let sql = if include_payload {
            "SELECT id, session_id, room_id, reason, captured_at, payload_json
             FROM raw_snapshots WHERE session_id = ? ORDER BY captured_at ASC, id ASC"
        } else {
            "SELECT id, session_id, room_id, reason, captured_at, NULL AS payload_json
             FROM raw_snapshots WHERE session_id = ? ORDER BY captured_at ASC, id ASC"
        };
        let rows: Vec<RawSnapshotRow> = sqlx::query_as(sql)
            .bind(session_id)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows)
    }

    pub async fn list_room_events(
        &self,
        room_id: i64,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<RoomEventRow>> {
        let rows: Vec<RoomEventRow> = sqlx::query_as(
            "SELECT * FROM room_events WHERE room_id = ? ORDER BY received_at DESC, id DESC LIMIT ? OFFSET ?",
        )
        .bind(room_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }
}

fn ensure_sqlite_parent_dir(database_url: &str) -> Result<()> {
    let path_str = database_url
        .strip_prefix("sqlite://")
        .or_else(|| database_url.strip_prefix("sqlite:"));
    if let Some(raw_path) = path_str {
        let clean = raw_path.split('?').next().unwrap_or(raw_path);
        if !clean.is_empty() && clean != ":memory:" {
            let path = Path::new(clean);
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).with_context(|| {
                    format!("failed to create sqlite parent dir: {}", parent.display())
                })?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bili::models::{ApiResponse, RoomPlayInfoData, extract_stream_variants};

    #[tokio::test]
    async fn test_sqlite_dedup_and_events() {
        let db = Database::connect("sqlite::memory:").await.unwrap();

        let origin_raw = include_str!("../fixtures/真原画.json");
        let origin: ApiResponse<RoomPlayInfoData> = serde_json::from_str(origin_raw).unwrap();
        let origin_data = origin.data.unwrap();
        let origin_variants = extract_stream_variants(&origin_data);

        let (session, is_new) = db
            .upsert_live_session(
                origin_data.room_id,
                origin_data.live_time,
                origin_data.uid,
                1000,
            )
            .await
            .unwrap();
        assert!(is_new);

        // First insert of origin variants
        let mut new_count = 0;
        for v in &origin_variants {
            if db.upsert_stream_variant(session.id, v, 1000).await.unwrap() {
                new_count += 1;
            }
        }
        assert_eq!(new_count, 3);
        db.insert_raw_snapshot(
            session.id,
            origin_data.room_id,
            "new_session",
            1000,
            origin_raw,
        )
        .await
        .unwrap();

        // Second poll with same origin variants -> should update, not insert
        let (session2, is_new2) = db
            .upsert_live_session(
                origin_data.room_id,
                origin_data.live_time,
                origin_data.uid,
                1010,
            )
            .await
            .unwrap();
        assert!(!is_new2);
        assert_eq!(session.id, session2.id);

        let mut new_count2 = 0;
        for v in &origin_variants {
            if db.upsert_stream_variant(session.id, v, 1010).await.unwrap() {
                new_count2 += 1;
            }
        }
        assert_eq!(new_count2, 0);

        // Degraded poll -> should insert 7 new variants
        let degraded_raw = include_str!("../fixtures/二压原画.json");
        let degraded: ApiResponse<RoomPlayInfoData> = serde_json::from_str(degraded_raw).unwrap();
        let degraded_variants = extract_stream_variants(&degraded.data.unwrap());
        let mut degraded_new = 0;
        for v in &degraded_variants {
            if db.upsert_stream_variant(session.id, v, 1300).await.unwrap() {
                degraded_new += 1;
            }
        }
        assert_eq!(degraded_new, 7);
        db.insert_raw_snapshot(
            session.id,
            origin_data.room_id,
            "new_variant",
            1300,
            degraded_raw,
        )
        .await
        .unwrap();

        let all_variants = db
            .list_stream_variants(session.id, &StreamFilter::default())
            .await
            .unwrap();
        assert_eq!(all_variants.len(), 10);
        let origin_only = db
            .list_stream_variants(
                session.id,
                &StreamFilter {
                    is_origin: Some(true),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(origin_only.len(), 3);
        assert_eq!(origin_only[0].seen_count, 2);

        let snaps = db.list_raw_snapshots(session.id, false).await.unwrap();
        assert_eq!(snaps.len(), 2);
        assert!(snaps[0].payload_json.is_none());

        db.update_session_room_change(session.id, Some("改标题了"), Some("单机"), None)
            .await
            .unwrap();
        let updated = db.get_session_by_id(session.id).await.unwrap().unwrap();
        assert_eq!(updated.title.as_deref(), Some("改标题了"));

        db.insert_room_event(&NewRoomEvent {
            room_id: origin_data.room_id,
            session_id: Some(session.id),
            event_type: "ROOM_CHANGE",
            title: Some("改标题了"),
            area_name: Some("单机"),
            parent_area_name: None,
            received_at: 1350,
            payload_json: "{}",
        })
        .await
        .unwrap();
        let events = db
            .list_room_events(origin_data.room_id, 10, 0)
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "ROOM_CHANGE");
    }
}
