use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;

use crate::metrics::Metrics;
use crate::tracker::Tracker;

#[derive(Clone)]
struct AppState {
    metrics: Arc<Metrics>,
    tracker: Arc<Tracker>,
    silence_alarm: Duration,
}

pub async fn serve(
    listen: String,
    metrics: Arc<Metrics>,
    tracker: Arc<Tracker>,
    silence_alarm: Duration,
) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/metrics", get(metrics_handler))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready_handler))
        .with_state(AppState {
            metrics,
            tracker,
            silence_alarm,
        });
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    tracing::info!(%listen, "metrics server listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn metrics_handler(State(s): State<AppState>) -> impl IntoResponse {
    s.metrics.render()
}

/// 200 while the source runs and upstream is not silent; 503 otherwise. A silent upstream and a
/// broken pipeline look the same to a consumer, so silence is reported, not hidden.
async fn ready_handler(State(s): State<AppState>) -> impl IntoResponse {
    let running = s.metrics.source_running.load(Ordering::SeqCst);
    let since = s.metrics.seconds_since_last_message();
    let silent = since.is_none_or(|secs| secs as u64 > s.silence_alarm.as_secs());
    let body = serde_json::json!({
        "source_running": running,
        "seconds_since_last_message": since,
        "upstream_silent": silent,
        "in_flight": s.tracker.in_flight(),
    });
    let code = if running && !silent {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, axum::Json(body))
}
