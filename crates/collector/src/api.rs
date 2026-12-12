use std::sync::Arc;

use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

const INDEX_HTML: &str = include_str!("../web/index.html");
const STYLE_CSS: &str = include_str!("../web/style.css");
const APP_JS: &str = include_str!("../web/app.js");

use crate::db::{
    Database, LiveSessionRow, RawSnapshotRow, RoomEventRow, StreamFilter, StreamVariantView,
};
use crate::probe::{SessionProbeResponse, StreamProbeResult, StreamProber};
use crate::worker::{RoomRuntimeState, SharedRoomStates};

#[derive(Clone)]
pub struct ApiState {
    pub db: Database,
    pub prober: StreamProber,
    pub room_states: SharedRoomStates,
    pub rooms: Vec<i64>,
    pub api_token: Option<Arc<String>>,
}

pub fn build_router(state: ApiState) -> Router {
    let protected = Router::new()
        .route("/api/rooms", get(list_rooms))
        .route("/api/rooms/{room_id}/latest", get(get_room_latest))
        .route("/api/rooms/{room_id}/events", get(list_room_events))
        .route("/api/sessions", get(list_sessions))
        .route("/api/sessions/{session_id}", get(get_session_detail))
        .route(
            "/api/sessions/{session_id}/streams",
            get(list_session_streams),
        )
        .route(
            "/api/sessions/{session_id}/snapshots",
            get(list_session_snapshots),
        )
        .route("/api/sessions/{session_id}/probe", get(probe_session))
        .route("/api/streams/{stream_id}/probe", get(probe_stream))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    Router::new()
        .route("/", get(serve_index))
        .route("/assets/style.css", get(serve_style))
        .route("/assets/app.js", get(serve_app_js))
        .route("/health", get(health))
        .merge(protected)
        .with_state(state)
}

async fn serve_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn serve_style() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        STYLE_CSS,
    )
}

async fn serve_app_js() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        APP_JS,
    )
}

async fn auth_middleware(
    State(state): State<ApiState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Response {
    let Some(expected) = state.api_token.as_deref() else {
        return next.run(request).await;
    };

    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    let x_api_key = headers.get("x-api-key").and_then(|v| v.to_str().ok());

    if bearer == Some(expected.as_str()) || x_api_key == Some(expected.as_str()) {
        next.run(request).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "unauthorized" })),
        )
            .into_response()
    }
}

#[derive(Serialize)]
struct HealthResp {
    status: &'static str,
    monitored_rooms: usize,
}

async fn health(State(state): State<ApiState>) -> Json<HealthResp> {
    Json(HealthResp {
        status: "ok",
        monitored_rooms: state.rooms.len(),
    })
}

#[derive(Serialize)]
struct RoomSummaryResp {
    runtime: RoomRuntimeState,
    latest_session: Option<LiveSessionRow>,
}

async fn list_rooms(
    State(state): State<ApiState>,
) -> Result<Json<Vec<RoomSummaryResp>>, (StatusCode, String)> {
    let snapshot = state.room_states.read().await.clone();
    let mut out = Vec::with_capacity(state.rooms.len());
    for &room_id in &state.rooms {
        let runtime = snapshot
            .get(&room_id)
            .cloned()
            .unwrap_or_else(|| RoomRuntimeState::new(room_id));
        let latest_session = state
            .db
            .get_latest_session(room_id)
            .await
            .map_err(internal_err)?;
        out.push(RoomSummaryResp {
            runtime,
            latest_session,
        });
    }
    Ok(Json(out))
}

#[derive(Serialize)]
struct SessionDetailResp {
    session: LiveSessionRow,
    streams: Vec<StreamVariantView>,
}

async fn get_room_latest(
    State(state): State<ApiState>,
    Path(room_id): Path<i64>,
) -> Result<Json<SessionDetailResp>, (StatusCode, String)> {
    let session = state
        .db
        .get_latest_session(room_id)
        .await
        .map_err(internal_err)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "no live session found".to_string()))?;
    let streams = state
        .db
        .list_stream_variants(session.id, &StreamFilter::default())
        .await
        .map_err(internal_err)?;
    Ok(Json(SessionDetailResp { session, streams }))
}

#[derive(Deserialize)]
struct PaginationQuery {
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn list_room_events(
    State(state): State<ApiState>,
    Path(room_id): Path<i64>,
    Query(q): Query<PaginationQuery>,
) -> Result<Json<Vec<RoomEventRow>>, (StatusCode, String)> {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let offset = q.offset.unwrap_or(0).max(0);
    let rows = state
        .db
        .list_room_events(room_id, limit, offset)
        .await
        .map_err(internal_err)?;
    Ok(Json(rows))
}

#[derive(Deserialize)]
struct SessionsQuery {
    room_id: Option<i64>,
    limit: Option<i64>,
    offset: Option<i64>,
}

async fn list_sessions(
    State(state): State<ApiState>,
    Query(q): Query<SessionsQuery>,
) -> Result<Json<Vec<LiveSessionRow>>, (StatusCode, String)> {
    let limit = q.limit.unwrap_or(20).clamp(1, 200);
    let offset = q.offset.unwrap_or(0).max(0);
    let rows = state
        .db
        .list_sessions(q.room_id, limit, offset)
        .await
        .map_err(internal_err)?;
    Ok(Json(rows))
}

async fn get_session_detail(
    State(state): State<ApiState>,
    Path(session_id): Path<i64>,
) -> Result<Json<SessionDetailResp>, (StatusCode, String)> {
    let session = state
        .db
        .get_session_by_id(session_id)
        .await
        .map_err(internal_err)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "session not found".to_string()))?;
    let streams = state
        .db
        .list_stream_variants(session.id, &StreamFilter::default())
        .await
        .map_err(internal_err)?;
    Ok(Json(SessionDetailResp { session, streams }))
}

#[derive(Deserialize)]
struct StreamsQuery {
    is_origin: Option<bool>,
    protocol: Option<String>,
    format: Option<String>,
    codec: Option<String>,
    suffix: Option<String>,
}

async fn list_session_streams(
    State(state): State<ApiState>,
    Path(session_id): Path<i64>,
    Query(q): Query<StreamsQuery>,
) -> Result<Json<Vec<StreamVariantView>>, (StatusCode, String)> {
    let filter = StreamFilter {
        is_origin: q.is_origin,
        protocol: q.protocol,
        format: q.format,
        codec: q.codec,
        suffix: q.suffix,
    };
    let rows = state
        .db
        .list_stream_variants(session_id, &filter)
        .await
        .map_err(internal_err)?;
    Ok(Json(rows))
}

#[derive(Deserialize)]
struct SnapshotsQuery {
    include_payload: Option<bool>,
}

async fn list_session_snapshots(
    State(state): State<ApiState>,
    Path(session_id): Path<i64>,
    Query(q): Query<SnapshotsQuery>,
) -> Result<Json<Vec<RawSnapshotRow>>, (StatusCode, String)> {
    let rows = state
        .db
        .list_raw_snapshots(session_id, q.include_payload.unwrap_or(false))
        .await
        .map_err(internal_err)?;
    Ok(Json(rows))
}

async fn probe_session(
    State(state): State<ApiState>,
    Path(session_id): Path<i64>,
) -> Result<Json<SessionProbeResponse>, (StatusCode, String)> {
    let session = state
        .db
        .get_session_by_id(session_id)
        .await
        .map_err(internal_err)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "session not found".to_string()))?;
    let streams = state
        .db
        .list_stream_variants(session.id, &StreamFilter::default())
        .await
        .map_err(internal_err)?;
    let resp = state
        .prober
        .probe_session(session.id, session.live_time, &streams)
        .await;
    Ok(Json(resp))
}

async fn probe_stream(
    State(state): State<ApiState>,
    Path(stream_id): Path<i64>,
) -> Result<Json<StreamProbeResult>, (StatusCode, String)> {
    let stream = state
        .db
        .get_stream_variant_by_id(stream_id)
        .await
        .map_err(internal_err)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                "stream variant not found".to_string(),
            )
        })?;
    let live_time = state
        .db
        .get_session_by_id(stream.session_id)
        .await
        .map_err(internal_err)?
        .map(|s| s.live_time)
        .unwrap_or(0);
    let res = state.prober.probe_one(&stream, live_time).await;
    Ok(Json(res))
}

fn internal_err(e: anyhow::Error) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use axum::body::Body;
    use axum::http::Request;
    use tokio::sync::RwLock;
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn test_api_health_and_bearer_auth() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        let state = ApiState {
            db,
            prober: StreamProber::new(false).unwrap(),
            room_states: Arc::new(RwLock::new(HashMap::new())),
            rooms: vec![21452505],
            api_token: Some(Arc::new("secret-token".to_string())),
        };
        let app = build_router(state);

        // /health does not require auth
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // /api/rooms without token -> 401
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/rooms")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // /api/rooms with valid Bearer token -> 200
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/rooms")
                    .header("authorization", "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Static frontend assets are served without auth so browser can prompt for token
        for (uri, expected_ct) in [
            ("/", "text/html"),
            ("/assets/style.css", "text/css"),
            ("/assets/app.js", "application/javascript"),
        ] {
            let resp = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "failed for {uri}");
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(
                ct.contains(expected_ct),
                "unexpected content-type for {uri}: {ct}"
            );
        }
    }
}
