use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};
use tracing::info;
use tracing_subscriber::EnvFilter;

use collector::api::{ApiState, build_router};
use collector::bili::BiliClient;
use collector::config::AppConfig;
use collector::db::Database;
use collector::probe::StreamProber;
use collector::worker::{RoomRuntimeState, spawn_room_workers};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,collector=info,bilibili_live_ws=info")),
        )
        .init();

    let config = Arc::new(AppConfig::load()?);
    info!(
        database_url = %config.database_url,
        rooms = ?config.rooms,
        poll_interval_secs = config.poll_interval_secs,
        degraded_poll_interval_secs = config.degraded_poll_interval_secs,
        fallback_poll_interval_secs = config.fallback_poll_interval_secs,
        ws_transport = ?config.ws_transport,
        http_bind = %config.http.bind,
        "loaded collector configuration"
    );

    let db = Database::connect(&config.database_url).await?;
    let bili = BiliClient::new(&config.cookie, config.use_system_proxy)?;

    let mut initial_states = HashMap::new();
    for &room_id in &config.rooms {
        initial_states.insert(room_id, RoomRuntimeState::new(room_id));
    }
    let room_states = Arc::new(RwLock::new(initial_states));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_handles = spawn_room_workers(
        Arc::clone(&config),
        bili,
        db.clone(),
        Arc::clone(&room_states),
        shutdown_rx.clone(),
    );

    let api_state = ApiState {
        db,
        prober: StreamProber::new(config.use_system_proxy)?,
        room_states,
        rooms: config.rooms.clone(),
        api_token: config.http.api_token.clone().map(Arc::new),
    };
    let app = build_router(api_state);
    let listener = TcpListener::bind(&config.http.bind)
        .await
        .with_context(|| format!("failed to bind HTTP server to {}", config.http.bind))?;
    info!(bind = %config.http.bind, "HTTP API server listening");

    let mut http_shutdown = shutdown_rx.clone();
    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = http_shutdown.changed().await;
    });

    tokio::select! {
        res = server => {
            res.context("HTTP server exited with error")?;
        }
        _ = shutdown_signal() => {
            info!("shutdown signal received");
            let _ = shutdown_tx.send(true);
        }
    }

    for handle in worker_handles {
        let _ = handle.await;
    }

    info!("collector stopped cleanly");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
