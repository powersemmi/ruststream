//! The console logger and the span bridge share the process's `tracing` subscriber when the
//! logger comes first, as in a service's generated `main`: the logger is installed before the app
//! is built, and the bridge joins it when the integration starts inside the runtime.

use std::error::Error;

use opentelemetry::trace::TraceContextExt as _;
use ruststream::logging;
use ruststream::otel::Otel;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bridge_joins_a_logger_installed_first() -> Result<(), Box<dyn Error>> {
    logging::init()?;
    // A closed local port: the exporter is built, never reached.
    let telemetry = Otel::builder()
        .otlp_endpoint("http://127.0.0.1:1")
        .build()
        .start()?;

    let span = tracing::info_span!("bridged");
    assert!(
        span.context().span().span_context().is_valid(),
        "a span opened after the start must carry an OpenTelemetry context",
    );
    assert!(
        logging::init().is_err(),
        "the logger is installed once and never replaced",
    );
    drop(span);
    telemetry.shutdown().await?;
    Ok(())
}
