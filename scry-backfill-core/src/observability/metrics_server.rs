//! HTTP server for Prometheus metrics exposition.

use crate::observability::Metrics;
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;

/// Metrics HTTP server for Prometheus scraping.
pub struct MetricsServer {
    metrics: Arc<Metrics>,
    address: String,
}

impl MetricsServer {
    /// Create a new metrics server.
    pub fn new(metrics: Arc<Metrics>, address: String) -> Self {
        Self { metrics, address }
    }

    /// Run the metrics server until shutdown signal is received.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) -> anyhow::Result<()> {
        let addr: SocketAddr = self.address.parse().map_err(|e| {
            anyhow::anyhow!("Invalid metrics server address '{}': {}", self.address, e)
        })?;

        let app = Router::new()
            .route("/metrics", get(metrics_handler))
            .route("/health", get(health_handler))
            .with_state(self.metrics);

        let listener = TcpListener::bind(addr).await?;
        info!(address = %addr, "Metrics server listening");

        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.wait_for(|&v| v).await;
                info!("Metrics server shutting down");
            })
            .await?;

        Ok(())
    }
}

/// Handler for GET /metrics - returns Prometheus text format.
async fn metrics_handler(State(metrics): State<Arc<Metrics>>) -> Response {
    let snap = metrics.snapshot();
    let output = format_prometheus(&snap);
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        output,
    )
        .into_response()
}

/// Handler for GET /health - returns health status.
async fn health_handler(State(metrics): State<Arc<Metrics>>) -> Response {
    let mode = metrics.get_mode();
    let status = match mode {
        crate::observability::OperationalMode::Error => "degraded",
        _ => "ok",
    };
    (
        StatusCode::OK,
        [("content-type", "application/json")],
        format!(r#"{{"status":"{}","mode":"{}"}}"#, status, mode_name(mode)),
    )
        .into_response()
}

fn mode_name(mode: crate::observability::OperationalMode) -> &'static str {
    match mode {
        crate::observability::OperationalMode::Idle => "idle",
        crate::observability::OperationalMode::Snapshotting => "snapshotting",
        crate::observability::OperationalMode::Streaming => "streaming",
        crate::observability::OperationalMode::Error => "error",
        crate::observability::OperationalMode::ShuttingDown => "shutting_down",
    }
}

/// Format metrics snapshot as Prometheus text exposition format.
fn format_prometheus(snap: &crate::observability::metrics::MetricsSnapshot) -> String {
    let mut out = String::with_capacity(4096);

    // Mode gauge
    out.push_str("# HELP scry_backfill_mode Current operational mode (0=Idle, 1=Snapshotting, 2=Streaming, 3=Error, 4=ShuttingDown)\n");
    out.push_str("# TYPE scry_backfill_mode gauge\n");
    out.push_str(&format!("scry_backfill_mode {}\n\n", snap.current_mode));

    // Snapshot metrics
    out.push_str("# HELP scry_backfill_snapshot_rows_total Total rows copied in snapshot phase\n");
    out.push_str("# TYPE scry_backfill_snapshot_rows_total counter\n");
    out.push_str(&format!(
        "scry_backfill_snapshot_rows_total {}\n\n",
        snap.snapshot_rows_total
    ));

    out.push_str("# HELP scry_backfill_snapshot_tables_completed Tables completed in snapshot phase\n");
    out.push_str("# TYPE scry_backfill_snapshot_tables_completed counter\n");
    out.push_str(&format!(
        "scry_backfill_snapshot_tables_completed {}\n\n",
        snap.snapshot_tables_completed
    ));

    // CDC event counters by operation type
    out.push_str("# HELP scry_backfill_cdc_events_total CDC events by operation type\n");
    out.push_str("# TYPE scry_backfill_cdc_events_total counter\n");
    out.push_str(&format!(
        "scry_backfill_cdc_events_total{{operation=\"insert\"}} {}\n",
        snap.cdc_inserts
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_events_total{{operation=\"update\"}} {}\n",
        snap.cdc_updates
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_events_total{{operation=\"delete\"}} {}\n",
        snap.cdc_deletes
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_events_total{{operation=\"begin\"}} {}\n",
        snap.cdc_begins
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_events_total{{operation=\"commit\"}} {}\n\n",
        snap.cdc_commits
    ));

    // Events received from proxies
    out.push_str("# HELP scry_backfill_events_received_total Events received from proxy clients\n");
    out.push_str("# TYPE scry_backfill_events_received_total counter\n");
    out.push_str(&format!(
        "scry_backfill_events_received_total {}\n\n",
        snap.events_received_total
    ));

    // CDC lag metrics
    out.push_str("# HELP scry_backfill_cdc_lag_bytes CDC replication lag in bytes\n");
    out.push_str("# TYPE scry_backfill_cdc_lag_bytes gauge\n");
    out.push_str(&format!(
        "scry_backfill_cdc_lag_bytes {}\n\n",
        snap.cdc_lag_bytes
    ));

    out.push_str(
        "# HELP scry_backfill_cdc_lag_milliseconds CDC replication lag in milliseconds\n",
    );
    out.push_str("# TYPE scry_backfill_cdc_lag_milliseconds gauge\n");
    out.push_str(&format!(
        "scry_backfill_cdc_lag_milliseconds {}\n\n",
        snap.cdc_lag_ms
    ));

    // CDC throughput
    out.push_str("# HELP scry_backfill_cdc_bytes_per_second CDC throughput in bytes per second\n");
    out.push_str("# TYPE scry_backfill_cdc_bytes_per_second gauge\n");
    out.push_str(&format!(
        "scry_backfill_cdc_bytes_per_second {}\n\n",
        snap.cdc_bytes_per_second
    ));

    out.push_str(
        "# HELP scry_backfill_cdc_events_per_second CDC throughput in events per second\n",
    );
    out.push_str("# TYPE scry_backfill_cdc_events_per_second gauge\n");
    out.push_str(&format!(
        "scry_backfill_cdc_events_per_second {}\n\n",
        snap.cdc_events_per_second
    ));

    // CDC LSN positions
    out.push_str("# HELP scry_backfill_cdc_lsn CDC LSN positions\n");
    out.push_str("# TYPE scry_backfill_cdc_lsn gauge\n");
    out.push_str(&format!(
        "scry_backfill_cdc_lsn{{type=\"received\"}} {}\n",
        snap.cdc_last_received_lsn
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_lsn{{type=\"applied\"}} {}\n",
        snap.cdc_last_applied_lsn
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_lsn{{type=\"flushed\"}} {}\n\n",
        snap.cdc_last_flushed_lsn
    ));

    // CDC stream health
    out.push_str("# HELP scry_backfill_cdc_keepalives_total Keepalive messages\n");
    out.push_str("# TYPE scry_backfill_cdc_keepalives_total counter\n");
    out.push_str(&format!(
        "scry_backfill_cdc_keepalives_total{{direction=\"received\"}} {}\n",
        snap.cdc_keepalives_received
    ));
    out.push_str(&format!(
        "scry_backfill_cdc_keepalives_total{{direction=\"sent\"}} {}\n\n",
        snap.cdc_keepalives_sent
    ));

    out.push_str("# HELP scry_backfill_cdc_stream_restarts_total Number of CDC stream restarts\n");
    out.push_str("# TYPE scry_backfill_cdc_stream_restarts_total counter\n");
    out.push_str(&format!(
        "scry_backfill_cdc_stream_restarts_total {}\n\n",
        snap.cdc_stream_restarts
    ));

    // CDC transactions
    out.push_str("# HELP scry_backfill_cdc_transactions_total Total transactions processed\n");
    out.push_str("# TYPE scry_backfill_cdc_transactions_total counter\n");
    out.push_str(&format!(
        "scry_backfill_cdc_transactions_total {}\n\n",
        snap.cdc_transactions_total
    ));

    out.push_str("# HELP scry_backfill_cdc_transactions_open Currently open transactions\n");
    out.push_str("# TYPE scry_backfill_cdc_transactions_open gauge\n");
    out.push_str(&format!(
        "scry_backfill_cdc_transactions_open {}\n\n",
        snap.cdc_transactions_open
    ));

    // WAL retention
    out.push_str("# HELP scry_backfill_wal_retention_bytes WAL retention in bytes\n");
    out.push_str("# TYPE scry_backfill_wal_retention_bytes gauge\n");
    out.push_str(&format!(
        "scry_backfill_wal_retention_bytes {}\n\n",
        snap.wal_retention_bytes
    ));

    out.push_str("# HELP scry_backfill_wal_disk_usage_percent Disk usage percentage on source\n");
    out.push_str("# TYPE scry_backfill_wal_disk_usage_percent gauge\n");
    out.push_str(&format!(
        "scry_backfill_wal_disk_usage_percent {}\n\n",
        snap.wal_disk_usage_percent
    ));

    // Error metrics
    out.push_str("# HELP scry_backfill_errors_total Errors by source\n");
    out.push_str("# TYPE scry_backfill_errors_total counter\n");
    out.push_str(&format!(
        "scry_backfill_errors_total{{source=\"source\"}} {}\n",
        snap.source_errors
    ));
    out.push_str(&format!(
        "scry_backfill_errors_total{{source=\"target\"}} {}\n\n",
        snap.target_errors
    ));

    // Retry metrics
    out.push_str("# HELP scry_backfill_retries_total Total retry attempts\n");
    out.push_str("# TYPE scry_backfill_retries_total counter\n");
    out.push_str(&format!(
        "scry_backfill_retries_total {}\n\n",
        snap.retries_total
    ));

    out.push_str("# HELP scry_backfill_retries_exhausted_total Retries that exhausted all attempts\n");
    out.push_str("# TYPE scry_backfill_retries_exhausted_total counter\n");
    out.push_str(&format!(
        "scry_backfill_retries_exhausted_total {}\n",
        snap.retries_exhausted
    ));

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_prometheus_format() {
        let metrics = Metrics::new();
        metrics.inc_snapshot_rows(1000);
        metrics.inc_cdc_event("insert");
        metrics.inc_cdc_event("insert");
        metrics.inc_cdc_event("update");
        metrics.set_mode(crate::observability::OperationalMode::Streaming);

        let snap = metrics.snapshot();
        let output = format_prometheus(&snap);

        assert!(output.contains("scry_backfill_mode 2"));
        assert!(output.contains("scry_backfill_snapshot_rows_total 1000"));
        assert!(output.contains("scry_backfill_cdc_events_total{operation=\"insert\"} 2"));
        assert!(output.contains("scry_backfill_cdc_events_total{operation=\"update\"} 1"));
        assert!(output.contains("# TYPE scry_backfill_mode gauge"));
        assert!(output.contains("# HELP scry_backfill_mode"));
    }

    #[test]
    fn test_mode_name() {
        assert_eq!(
            mode_name(crate::observability::OperationalMode::Idle),
            "idle"
        );
        assert_eq!(
            mode_name(crate::observability::OperationalMode::Streaming),
            "streaming"
        );
    }
}
