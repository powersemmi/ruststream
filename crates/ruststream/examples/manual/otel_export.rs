//! The service of `examples/otel_export.rs` without the `macros` feature: the handler is a named
//! type that reads the business instruments off the context, and `main` is written by hand.
//!
//! ```text
//! cargo run --example manual_otel_export --no-default-features \
//!     --features testing,memory,json,otel -- run
//! cargo test --example manual_otel_export --no-default-features \
//!     --features testing,memory,json,otel
//! ```
//!
//! Point `otlp_endpoint` at a running collector (`docker run -p 4317:4317 otel/opentelemetry-collector`)
//! to see the spans and metrics arrive; without one the exporter retries quietly in the
//! background while the service keeps working.

use std::future::ready;
use std::process::ExitCode;

use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::Counter;
use ruststream::memory::prelude::*;
use ruststream::otel::{Otel, OtelInitError, RunningOtel};
use ruststream::runtime::cli::run_main;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct Order {
    id: u64,
}

// `#[derive(Outgoing)]` with no `name`, by hand: the call site names the destination.
impl OutgoingDestination for Order {
    type Form = CallerName;
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

// --8<-- [start:business_metric]
/// The service's own instruments, built once at startup against the global meter, so they
/// export through the same pipeline as the dispatch metrics.
#[derive(Clone)]
struct OrderMetrics {
    accepted: Counter<u64>,
}

// A hand-written handler reads the state whole off the context, so it needs no `FromRef`.
struct AppState {
    /// The running export, flushed by the shutdown hook.
    telemetry: RunningOtel,
    metrics: OrderMetrics,
}

struct Accept;

// The state is the last axis of `Handle`; the mount checks it against the app's.
impl Handle<Order, (), (), (), AppState> for Accept {
    fn handle(
        &self,
        _order: &Order,
        _outs: &(),
        ctx: &mut Context<'_, (), AppState>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        ctx.state()
            .metrics
            .accepted
            .add(1, &[KeyValue::new("region", "eu")]);
        ready(Ok(()))
    }
}
// --8<-- [end:business_metric]

// --8<-- [start:main]
// The integration is configured here and started inside the runtime, by the app's hooks.
fn app() -> impl App {
    let otel = Otel::builder()
        .service_name("orders")
        .otlp_endpoint("http://localhost:4317")
        .messaging_system("memory")
        .attribute("deployment.environment", "dev")
        .build();
    service(otel)
}

// What `#[ruststream::app]` writes: the command line on a multi-threaded Tokio runtime.
fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:main]

// --8<-- [start:app]
fn service(otel: Otel) -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        // Per delivery: consumed, processing time, outcomes, in flight, queue time.
        .layer(otel.consume_layer())
        // Per publish: sent, operation time, payload size, the publish-time stamp.
        .publish_layer(otel.publish_layer())
        // Inside the runtime, before the brokers connect: the exporters start, then the
        // service's own instruments are built on the meter they installed.
        .on_startup(async move |()| {
            let telemetry = otel.start()?;
            Ok::<_, OtelInitError>(AppState {
                telemetry,
                metrics: OrderMetrics {
                    accepted: global::meter("orders")
                        .u64_counter("orders_accepted")
                        .build(),
                },
            })
        })
        // Ships the last spans and metric points once the brokers have shut down.
        .after_shutdown(async move |state| state.telemetry.shutdown().await)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(subscriber("orders", Accept).build())
        })
}
// --8<-- [end:app]

// `app` exports to a collector; this test attaches in-memory providers to the same service instead.
#[cfg(test)]
mod tests {
    #[cfg(feature = "logging")]
    use std::env;
    use std::error::Error;
    #[cfg(feature = "logging")]
    use std::process::Command;

    use opentelemetry::global;
    use opentelemetry_sdk::metrics::data::{ResourceMetrics, ScopeMetrics};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
    use opentelemetry_sdk::trace::SdkTracerProvider;
    #[cfg(feature = "logging")]
    use ruststream::logging;
    use ruststream::memory::prelude::*;
    use ruststream::otel::Otel;
    use ruststream::testing::TestApp;

    #[cfg(feature = "logging")]
    use super::app;
    use super::{Order, service};

    #[tokio::test]
    async fn the_dispatch_and_business_metrics_are_exported() -> Result<(), Box<dyn Error>> {
        let exporter = InMemoryMetricExporter::default();
        let meters = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        // What `start` does for the business instruments: the global meter is this provider.
        global::set_meter_provider(meters.clone());
        let otel = Otel::builder()
            .messaging_system("memory")
            .attach(SdkTracerProvider::default(), meters);

        let tb = TestApp::start(service(otel)).await?;
        let orders = tb.broker::<MemoryBroker>();
        orders
            .message(&Order { id: 7 })
            .to("orders")
            .publish()
            .await?;
        orders.subscriber("orders").assert_called_once();
        // The service's own `after_shutdown` flushes the points.
        tb.shutdown().await?;

        let batches = exporter.get_finished_metrics()?;
        let names: Vec<String> = batches
            .iter()
            .flat_map(ResourceMetrics::scope_metrics)
            .flat_map(ScopeMetrics::metrics)
            .map(|metric| metric.name().to_owned())
            .collect();
        for name in [
            "messaging.client.consumed.messages",
            "ruststream.messages.processed",
            "orders_accepted",
        ] {
            assert!(
                names.iter().any(|n| n == name),
                "`{name}` not exported: {names:?}"
            );
        }
        Ok(())
    }

    // `main` installs the console logger before it builds the app, and the export starts inside
    // the runtime: the span bridge joins the logger instead of failing the startup.
    #[cfg(feature = "logging")]
    #[tokio::test]
    async fn the_service_starts_beside_the_console_logger() -> Result<(), Box<dyn Error>> {
        if !in_own_process("the_service_starts_beside_the_console_logger") {
            return Ok(());
        }
        logging::init()?;
        let tb = TestApp::start(app()).await?;
        tb.shutdown().await?;
        Ok(())
    }

    /// Whether this is the child process the test `name` runs in. The real export installs the
    /// process globals the test above reads, so its test runs in a process of its own: the
    /// parent runs it there and asserts it passed.
    #[cfg(feature = "logging")]
    fn in_own_process(name: &str) -> bool {
        const CHILD: &str = "RUSTSTREAM_EXAMPLE_OWN_PROCESS";
        if env::var_os(CHILD).is_some() {
            return true;
        }
        let path = module_path!().split_once("::").map_or("", |(_, path)| path);
        let output = Command::new(env::current_exe().expect("test binary path"))
            .args([format!("{path}::{name}").as_str(), "--exact"])
            .env(CHILD, "1")
            .output()
            .expect("child test process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr),
        );
        false
    }
}
