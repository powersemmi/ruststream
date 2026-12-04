//! The console logger and the span bridge share the process's `tracing` subscriber when the
//! bridge comes first, as in a hand-written `main` that starts the export before the logger.

use std::error::Error;

use opentelemetry::trace::TraceContextExt as _;
use ruststream::logging;
use ruststream::otel::Otel;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_logger_joins_a_bridge_installed_first() -> Result<(), Box<dyn Error>> {
    // A closed local port: the exporter is built, never reached.
    let telemetry = Otel::builder()
        .otlp_endpoint("http://127.0.0.1:1")
        .build()
        .start()?;
    logging::init()?;

    let span = tracing::info_span!("bridged");
    assert!(
        span.context().span().span_context().is_valid(),
        "the logger must keep the bridge it found",
    );
    drop(span);
    telemetry.shutdown().await?;
    Ok(())
}
