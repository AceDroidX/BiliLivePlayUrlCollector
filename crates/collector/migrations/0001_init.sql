CREATE TABLE IF NOT EXISTS live_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id INTEGER NOT NULL,
    live_time INTEGER NOT NULL,
    uid INTEGER,
    uname TEXT,
    title TEXT,
    area_name TEXT,
    parent_area_name TEXT,
    cover TEXT,
    live_id_str TEXT,
    first_seen_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    ended_at INTEGER,
    UNIQUE(room_id, live_time)
);

CREATE TABLE IF NOT EXISTS stream_variants (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL REFERENCES live_sessions(id) ON DELETE CASCADE,
    protocol_name TEXT NOT NULL,
    format_name TEXT NOT NULL,
    codec_name TEXT NOT NULL,
    current_qn INTEGER NOT NULL,
    accept_qn_json TEXT NOT NULL,
    suffix TEXT NOT NULL,
    is_origin INTEGER NOT NULL,
    normalized_path TEXT NOT NULL,
    stream_session TEXT,
    base_url TEXT NOT NULL,
    master_url TEXT,
    width INTEGER,
    height INTEGER,
    realtime_avg_bw INTEGER,
    origin_bitrate INTEGER,
    expires_at INTEGER,
    url_info_json TEXT NOT NULL,
    primary_url TEXT NOT NULL,
    first_seen_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    seen_count INTEGER NOT NULL DEFAULT 1,
    UNIQUE(session_id, protocol_name, format_name, codec_name, current_qn, suffix, normalized_path)
);

CREATE TABLE IF NOT EXISTS raw_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL REFERENCES live_sessions(id) ON DELETE CASCADE,
    room_id INTEGER NOT NULL,
    reason TEXT NOT NULL,
    captured_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS room_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id INTEGER NOT NULL,
    session_id INTEGER REFERENCES live_sessions(id) ON DELETE SET NULL,
    event_type TEXT NOT NULL,
    title TEXT,
    area_name TEXT,
    parent_area_name TEXT,
    received_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_live_sessions_room_time ON live_sessions(room_id, live_time DESC);
CREATE INDEX IF NOT EXISTS idx_stream_variants_session_origin ON stream_variants(session_id, is_origin);
CREATE INDEX IF NOT EXISTS idx_raw_snapshots_session ON raw_snapshots(session_id, captured_at);
CREATE INDEX IF NOT EXISTS idx_room_events_room_time ON room_events(room_id, received_at DESC);
