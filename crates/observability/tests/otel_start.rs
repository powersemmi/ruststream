//! The OpenTelemetry integration started the way a service starts it: the app is built before the
//! runtime exists, and the OTLP exporters are built inside it.

#[path = "../../runtime/tests/support/common.rs"]
mod common;

use std::error::Error;
use std::time::{Duration, Instant};

use opentelemetry::global;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use ruststream::memory::MemoryBroker;
use ruststream::otel::{Otel, OtelInitError, RunningOtel};
use ruststream::runtime::{App, AppInfo, HandlerOutcome, RustStream};
use ruststream::subscriber;
use ruststream::testing::TestApp;
use tokio::runtime::Builder;

use common::Order;

#[subscriber("otel.start")]
async fn consume(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// What the app keeps from its startup: the running integration, for the final flush.
struct AppState {
    telemetry: RunningOtel,
}

/// A service that starts the integration from `on_startup` and flushes it from `after_shutdown`,
/// exporting to a closed local port: the exporter is built, and every export fails at once.
fn service() -> impl App {
    let otel = Otel::builder()
        .tracing_bridge(false)
        .otlp_endpoint("http://127.0.0.1:1")
        .messaging_system("memory")
        .build();
    RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .publish_layer(otel.publish_layer())
        .on_startup(async move |()| {
            let telemetry = otel.start()?;
            Ok::<_, OtelInitError>(AppState { telemetry })
        })
        .after_shutdown(async move |state| state.telemetry.shutdown().await)
        .with_broker(MemoryBroker::new(), |b| b.include(consume))
}

#[test]
fn a_real_otlp_exporter_starts_inside_the_runtime() -> Result<(), Box<dyn Error>> {
    let app = service();
    Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async move {
            let tb = TestApp::start(app).await?;
            tb.message(&Order { id: 1 })
                .to("otel.start")
                .publish()
                .await?;
            tb.broker::<MemoryBroker>()
                .subscriber("otel.start")
                .assert_called_once();
            tb.shutdown().await?;
            Ok::<_, Box<dyn Error>>(())
        })?;
    Ok(())
}

#[tokio::test]
async fn the_final_flush_does_not_stall_a_current_thread_runtime() -> Result<(), Box<dyn Error>> {
    // The OTLP exporter sends through this runtime: a flush that blocked its only thread would
    // wait out the SDK's timeout instead of failing at once against the closed port.
    let tb = TestApp::start(service()).await?;
    tb.message(&Order { id: 3 })
        .to("otel.start")
        .publish()
        .await?;
    let begun = Instant::now();
    tb.shutdown().await?;
    let took = begun.elapsed();
    assert!(
        took < Duration::from_secs(2),
        "the final flush took {took:?}"
    );
    Ok(())
}

#[tokio::test]
async fn dropping_the_running_integration_does_not_block() -> Result<(), Box<dyn Error>> {
    let otel = Otel::builder()
        .tracing_bridge(false)
        .otlp_endpoint("http://127.0.0.1:1")
        .build();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(consume));
    let telemetry = otel.start()?;
    let tb = TestApp::start(app).await?;
    tb.message(&Order { id: 4 })
        .to("otel.start")
        .publish()
        .await?;
    tb.shutdown().await?;
    // A later integration took the globals over, so the dropped handles are the last ones. A
    // point is buffered and the exporter needs this runtime's only thread: a drop that flushed
    // here would block on it until the SDK's timeout.
    global::set_meter_provider(SdkMeterProvider::default());
    let begun = Instant::now();
    drop(telemetry);
    let took = begun.elapsed();
    assert!(took < Duration::from_secs(1), "the drop took {took:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_layers_pass_traffic_through_before_the_start() -> Result<(), Box<dyn Error>> {
    // Never started: the layers hold no provider, record nothing, and stay out of the way.
    let otel = Otel::builder().build();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .publish_layer(otel.publish_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(consume));
    let tb = TestApp::start(app).await?;
    tb.message(&Order { id: 2 })
        .to("otel.start")
        .publish()
        .await?;
    tb.broker::<MemoryBroker>()
        .subscriber("otel.start")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}
