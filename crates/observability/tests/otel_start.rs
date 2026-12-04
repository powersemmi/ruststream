//! The OpenTelemetry integration started the way a service starts it: the app is built before the
//! runtime exists, and the OTLP exporters are built inside it.

#[path = "../../runtime/tests/support/common.rs"]
mod common;

use std::error::Error;

use ruststream::memory::MemoryBroker;
use ruststream::otel::Otel;
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
use ruststream::subscriber;
use ruststream::testing::TestApp;
use tokio::runtime::Builder;

use common::Order;

#[subscriber("otel.start")]
async fn consume(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[test]
fn a_real_otlp_exporter_starts_inside_the_runtime() -> Result<(), Box<dyn Error>> {
    // A closed local port: the exporter is built, never reached.
    let otel = Otel::builder()
        .tracing_bridge(false)
        .otlp_endpoint("http://127.0.0.1:1")
        .messaging_system("memory")
        .build();
    let started = otel.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .publish_layer(otel.publish_layer())
        .on_startup(async move |()| started.start())
        .after_shutdown(async move |_| otel.shutdown())
        .with_broker(MemoryBroker::new(), |b| b.include(consume));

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
    // Nothing was exported, so there is nothing to flush.
    otel.shutdown()?;
    Ok(())
}
