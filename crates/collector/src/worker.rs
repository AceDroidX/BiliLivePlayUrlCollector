use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bilibili_live_ws::{
    KeepLiveConnection, KeepLiveOptions, KeepLiveTcp, KeepLiveWs, LiveEvent, LiveOptions,
    TcpOptions, WsOptions,
};
use serde::Serialize;
use tokio::sync::{RwLock, broadcast, watch};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, info, warn};

use crate::bili::BiliClient;
use crate::bili::models::extract_stream_variants;
use crate::config::{AppConfig, WsTransport};
use crate::db::Database;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PollMode {
    Offline,
    LiveFast,
    LiveDegraded,
}

#[derive(Debug, Clone, Serialize)]
pub struct RoomRuntimeState {
    pub room_id: i64,
    pub live_status: i64,
    pub poll_mode: PollMode,
    pub current_session_id: Option<i64>,
    pub current_live_time: Option<i64>,
    pub ws_connected: bool,
    pub online: u32,
    pub ws_last_heartbeat_at: Option<i64>,
    pub last_poll_at: Option<i64>,
    pub last_error: Option<String>,
}

impl RoomRuntimeState {
    pub fn new(room_id: i64) -> Self {
        Self {
            room_id,
            live_status: 0,
            poll_mode: PollMode::Offline,
            current_session_id: None,
            current_live_time: None,
            ws_connected: false,
            online: 0,
            ws_last_heartbeat_at: None,
            last_poll_at: None,
            last_error: None,
        }
    }
}

pub type SharedRoomStates = Arc<RwLock<HashMap<i64, RoomRuntimeState>>>;

pub fn spawn_room_workers(
    config: Arc<AppConfig>,
    bili: BiliClient,
    db: Database,
    states: SharedRoomStates,
    shutdown_rx: watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut handles = Vec::with_capacity(config.rooms.len());
    for (idx, &room_id) in config.rooms.iter().enumerate() {
        let cfg = Arc::clone(&config);
        let bili_c = bili.clone();
        let db_c = db.clone();
        let states_c = Arc::clone(&states);
        let rx = shutdown_rx.clone();

        handles.push(tokio::spawn(async move {
            // Slight stagger on startup to spread initial HTTP calls
            if idx > 0 {
                tokio::time::sleep(Duration::from_millis(200 * idx as u64)).await;
            }
            run_room_worker(room_id, cfg, bili_c, db_c, states_c, rx).await;
        }));
    }
    handles
}

fn start_long_connection(
    room_id: i64,
    transport: WsTransport,
    use_system_proxy: bool,
    bili: BiliClient,
) -> KeepLiveConnection {
    let keep_opts = KeepLiveOptions::default();
    let uid = bili.uid();
    let buvid = bili.buvid().map(String::from);

    match transport {
        WsTransport::Ws => {
            KeepLiveWs::start_with_provider(room_id as u64, keep_opts, move || {
                let bili = bili.clone();
                let buvid = buvid.clone();
                Box::pin(async move {
                    let conf = bili
                        .get_danmu_info(room_id)
                        .await
                        .map_err(|e| bilibili_live_ws::Error::Api {
                            code: -1,
                            message: e.to_string(),
                        })?;
                    Ok(WsOptions {
                        address: conf.address,
                        use_system_proxy,
                        headers: vec![
                            ("Origin".to_string(), "https://live.bilibili.com".to_string()),
                            (
                                "User-Agent".to_string(),
                                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36".to_string(),
                            ),
                        ],
                        live: LiveOptions {
                            protover: 3,
                            key: Some(conf.key),
                            uid,
                            buvid,
                            ..LiveOptions::default()
                        },
                        ..WsOptions::default()
                    })
                })
            })
        }
        WsTransport::Tcp => {
            KeepLiveTcp::start_with_provider(room_id as u64, keep_opts, move || {
                let bili = bili.clone();
                let buvid = buvid.clone();
                Box::pin(async move {
                    let conf = bili
                        .get_danmu_info(room_id)
                        .await
                        .map_err(|e| bilibili_live_ws::Error::Api {
                            code: -1,
                            message: e.to_string(),
                        })?;
                    Ok(TcpOptions {
                        host: conf.host,
                        port: conf.port,
                        live: LiveOptions {
                            protover: 3,
                            key: Some(conf.key),
                            uid,
                            buvid,
                            ..LiveOptions::default()
                        },
                    })
                })
            })
        }
    }
}

async fn run_room_worker(
    room_id: i64,
    config: Arc<AppConfig>,
    bili: BiliClient,
    db: Database,
    states: SharedRoomStates,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    info!(room_id, transport = ?config.ws_transport, "starting room worker");

    // Restore latest active (un-ended) session if any
    let mut current_session_id: Option<i64> = None;
    let mut current_live_time: Option<i64> = None;
    if let Ok(Some(latest)) = db.get_latest_session(room_id).await
        && latest.ended_at.is_none()
    {
        current_session_id = Some(latest.id);
        current_live_time = Some(latest.live_time);
    }

    let ws_conn = start_long_connection(
        room_id,
        config.ws_transport,
        config.use_system_proxy,
        bili.clone(),
    );
    let mut ws_rx = ws_conn.subscribe();

    // Initial poll on startup to detect if room is already live
    let mut mode = poll_once(
        room_id,
        &config,
        &bili,
        &db,
        &states,
        &mut current_session_id,
        &mut current_live_time,
        false,
    )
    .await;

    let mut next_poll = next_poll_instant(mode, &config);

    loop {
        let poll_sleep = async {
            match next_poll {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!(room_id, "shutting down room worker");
                    ws_conn.close();
                    break;
                }
            }
            _ = poll_sleep => {
                mode = poll_once(
                    room_id,
                    &config,
                    &bili,
                    &db,
                    &states,
                    &mut current_session_id,
                    &mut current_live_time,
                    false,
                ).await;
                next_poll = next_poll_instant(mode, &config);
            }
            ev = ws_rx.recv() => {
                match ev {
                    Ok(LiveEvent::Live) => {
                        info!(room_id, "danmaku long connection established");
                        update_state(&states, room_id, |s| {
                            s.ws_connected = true;
                            s.last_error = None;
                        }).await;
                    }
                    Ok(LiveEvent::Heartbeat(online)) => {
                        let now = unix_now();
                        update_state(&states, room_id, |s| {
                            s.ws_connected = true;
                            s.online = online;
                            s.ws_last_heartbeat_at = Some(now);
                        }).await;
                    }
                    Ok(LiveEvent::Close) => {
                        warn!(room_id, "danmaku connection closed, waiting for reconnect");
                        update_state(&states, room_id, |s| {
                            s.ws_connected = false;
                        }).await;
                    }
                    Ok(LiveEvent::Timeout) => {
                        warn!(room_id, "danmaku heartbeat timeout, reconnecting");
                        update_state(&states, room_id, |s| {
                            s.ws_connected = false;
                            s.last_error = Some("ws heartbeat timeout".to_string());
                        }).await;
                    }
                    Ok(LiveEvent::Error(err)) => {
                        warn!(room_id, error = %err, "danmaku connection error");
                        update_state(&states, room_id, |s| {
                            s.last_error = Some(err);
                        }).await;
                    }
                    Ok(ev @ LiveEvent::Message { .. }) => {
                        let now = unix_now();
                        if ev.is_live_start() {
                            info!(room_id, prev_mode = ?mode, "received LIVE event (stream start / re-push), polling immediately in fast mode");
                            let payload = match &ev {
                                LiveEvent::Message { raw, .. } => raw.to_string(),
                                _ => "{}".to_string(),
                            };
                            if let Err(e) = db
                                .insert_room_event(room_id, current_session_id, "LIVE", None, None, None, now, &payload)
                                .await
                            {
                                warn!(room_id, error = %e, "failed to record LIVE event");
                            }

                            // Immediately poll and force LiveFast mode so we catch origin stream on new push
                            mode = poll_once(
                                room_id,
                                &config,
                                &bili,
                                &db,
                                &states,
                                &mut current_session_id,
                                &mut current_live_time,
                                true,
                            ).await;
                            next_poll = next_poll_instant(mode, &config);
                        } else if ev.is_preparing() {
                            info!(room_id, "received PREPARING event (stream offline)");
                            let payload = match &ev {
                                LiveEvent::Message { raw, .. } => raw.to_string(),
                                _ => "{}".to_string(),
                            };
                            if let Err(e) = db
                                .insert_room_event(room_id, current_session_id, "PREPARING", None, None, None, now, &payload)
                                .await
                            {
                                warn!(room_id, error = %e, "failed to record PREPARING event");
                            }
                            if let Some(sid) = current_session_id.take()
                                && let Err(e) = db.mark_session_ended(sid, now).await
                            {
                                warn!(room_id, session_id = sid, error = %e, "failed to mark session ended");
                            }
                            current_live_time = None;
                            mode = PollMode::Offline;
                            update_state(&states, room_id, |s| {
                                s.live_status = 0;
                                s.poll_mode = PollMode::Offline;
                                s.current_session_id = None;
                                s.current_live_time = None;
                            }).await;
                            next_poll = next_poll_instant(mode, &config);
                        } else if let Some(rc) = ev.as_room_change() {
                            info!(
                                room_id,
                                title = ?rc.title,
                                area_name = ?rc.area_name,
                                "received ROOM_CHANGE event"
                            );
                            let payload = match &ev {
                                LiveEvent::Message { raw, .. } => raw.to_string(),
                                _ => "{}".to_string(),
                            };
                            if let Err(e) = db
                                .insert_room_event(
                                    room_id,
                                    current_session_id,
                                    "ROOM_CHANGE",
                                    rc.title.as_deref(),
                                    rc.area_name.as_deref(),
                                    rc.parent_area_name.as_deref(),
                                    now,
                                    &payload,
                                )
                                .await
                            {
                                warn!(room_id, error = %e, "failed to record ROOM_CHANGE event");
                            }
                            if let Some(sid) = current_session_id
                                && let Err(e) = db
                                    .update_session_room_change(
                                        sid,
                                        rc.title.as_deref(),
                                        rc.area_name.as_deref(),
                                        rc.parent_area_name.as_deref(),
                                    )
                                    .await
                            {
                                warn!(room_id, session_id = sid, error = %e, "failed to update session title");
                            }
                        } else {
                            debug!(room_id, cmd = ?ev.cmd(), "ignoring danmaku message");
                        }
                    }
                    Ok(LiveEvent::Open) => {}
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(room_id, lagged = n, "room worker lagged on ws events");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        warn!(room_id, "ws broadcast channel closed");
                        break;
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn poll_once(
    room_id: i64,
    config: &AppConfig,
    bili: &BiliClient,
    db: &Database,
    states: &SharedRoomStates,
    current_session_id: &mut Option<i64>,
    current_live_time: &mut Option<i64>,
    force_fast_mode: bool,
) -> PollMode {
    let now = unix_now();
    match bili.get_room_play_info(room_id).await {
        Ok((data, raw_json)) => {
            if data.live_status == 1 && data.live_time > 0 {
                let (session, is_new_session) = match db
                    .upsert_live_session(data.room_id, data.live_time, data.uid, now)
                    .await
                {
                    Ok(res) => res,
                    Err(e) => {
                        warn!(room_id, error = %e, "failed to upsert live session");
                        update_state(states, room_id, |s| {
                            s.last_poll_at = Some(now);
                            s.last_error = Some(e.to_string());
                        })
                        .await;
                        return PollMode::LiveFast;
                    }
                };

                *current_session_id = Some(session.id);
                *current_live_time = Some(session.live_time);

                if is_new_session || session.title.is_none() {
                    match bili.get_room_base_info(room_id).await {
                        Ok(Some(base_info)) => {
                            if let Err(e) = db.update_session_base_info(session.id, &base_info).await
                            {
                                warn!(room_id, error = %e, "failed to update session base info");
                            } else {
                                info!(
                                    room_id,
                                    session_id = session.id,
                                    title = %base_info.title,
                                    uname = %base_info.uname,
                                    "saved live session base info"
                                );
                            }
                        }
                        Ok(None) => {
                            warn!(room_id, "getRoomBaseInfo returned no entry for room");
                        }
                        Err(e) => {
                            warn!(room_id, error = %e, "failed to fetch getRoomBaseInfo");
                        }
                    }
                }

                let variants = extract_stream_variants(&data);
                let mut has_new_variant = false;
                for v in &variants {
                    match db.upsert_stream_variant(session.id, v, now).await {
                        Ok(inserted) => {
                            if inserted {
                                has_new_variant = true;
                                info!(
                                    room_id,
                                    session_id = session.id,
                                    protocol = %v.protocol_name,
                                    format = %v.format_name,
                                    codec = %v.codec_name,
                                    suffix = %v.suffix,
                                    is_origin = v.is_origin,
                                    "captured new stream variant"
                                );
                            }
                        }
                        Err(e) => {
                            warn!(room_id, error = %e, "failed to upsert stream variant");
                        }
                    }
                }

                if config.save_raw_snapshots && (is_new_session || has_new_variant) {
                    let reason = if is_new_session {
                        "new_session"
                    } else {
                        "new_variant"
                    };
                    if let Err(e) = db
                        .insert_raw_snapshot(session.id, room_id, reason, now, &raw_json)
                        .await
                    {
                        warn!(room_id, error = %e, "failed to insert raw snapshot");
                    }
                }

                let has_origin = variants.iter().any(|v| v.is_origin);
                let next_mode = if force_fast_mode {
                    PollMode::LiveFast
                } else if !variants.is_empty() && !has_origin {
                    PollMode::LiveDegraded
                } else {
                    PollMode::LiveFast
                };

                update_state(states, room_id, |s| {
                    s.live_status = data.live_status;
                    s.poll_mode = next_mode;
                    s.current_session_id = Some(session.id);
                    s.current_live_time = Some(session.live_time);
                    s.last_poll_at = Some(now);
                    s.last_error = None;
                })
                .await;

                next_mode
            } else {
                if !force_fast_mode {
                    if let Some(sid) = current_session_id.take()
                        && let Err(e) = db.mark_session_ended(sid, now).await
                    {
                        warn!(room_id, session_id = sid, error = %e, "failed to mark session ended");
                    }
                    *current_live_time = None;
                }

                let next_mode = if force_fast_mode {
                    // Stream may still be warming up right after LIVE WS event
                    PollMode::LiveFast
                } else {
                    PollMode::Offline
                };

                update_state(states, room_id, |s| {
                    s.live_status = data.live_status;
                    s.poll_mode = next_mode;
                    if !force_fast_mode {
                        s.current_session_id = None;
                        s.current_live_time = None;
                    }
                    s.last_poll_at = Some(now);
                    s.last_error = None;
                })
                .await;

                next_mode
            }
        }
        Err(e) => {
            warn!(room_id, error = %e, "getRoomPlayInfo poll failed");
            let fallback_mode = if force_fast_mode || current_session_id.is_some() {
                PollMode::LiveFast
            } else {
                PollMode::Offline
            };
            update_state(states, room_id, |s| {
                s.last_poll_at = Some(now);
                s.last_error = Some(e.to_string());
                s.poll_mode = fallback_mode;
            })
            .await;
            fallback_mode
        }
    }
}

fn next_poll_instant(mode: PollMode, config: &AppConfig) -> Option<Instant> {
    match mode {
        PollMode::LiveFast => Some(Instant::now() + Duration::from_secs(config.poll_interval_secs)),
        PollMode::LiveDegraded => {
            Some(Instant::now() + Duration::from_secs(config.degraded_poll_interval_secs))
        }
        PollMode::Offline => {
            if config.fallback_poll_interval_secs == 0 {
                None
            } else {
                Some(Instant::now() + Duration::from_secs(config.fallback_poll_interval_secs))
            }
        }
    }
}

async fn update_state<F>(states: &SharedRoomStates, room_id: i64, f: F)
where
    F: FnOnce(&mut RoomRuntimeState),
{
    let mut guard = states.write().await;
    let entry = guard
        .entry(room_id)
        .or_insert_with(|| RoomRuntimeState::new(room_id));
    f(entry);
}

pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
