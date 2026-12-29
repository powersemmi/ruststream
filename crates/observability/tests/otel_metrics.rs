//! Integration tests for the `otel` feature's dispatch metrics, collected through an in-memory
//! exporter (no collector, no network): the consume layer's per-delivery instruments and the
//! publish layer's per-publish instruments, both labeled per handler.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

#[path = "../../runtime/tests/support/bare_queue.rs"]
mod bare_queue;
#[path = "../../runtime/tests/support/common.rs"]
mod common;

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use allocation_counter::measure;
use opentelemetry::global;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::trace::{Span as _, Tracer as _};
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, HistogramDataPoint, MetricData, ResourceMetrics, ScopeMetrics, SumDataPoint,
};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, Instrument, SdkMeterProvider, Stream};
use opentelemetry_sdk::trace::SdkTracerProvider;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryPublish, MemoryPublisher, Retention,
};
use ruststream::otel::{Otel, PUBLISH_TIME_HEADER, RunningOtel};
use ruststream::runtime::{
    App, AppInfo, DefaultSlot, ForReply, HandlerOutcome, Names, Out, Outgoing as OutgoingView,
    PublishContext, PublishExt, PublishLayer, PublishNext, PublishPipeline, PublishTransform,
    RustStream,
};
use ruststream::testing::{TestApp, expect_published};
use ruststream::{
    FromFramework, HeaderMap, Outgoing, OutgoingFor, PairError, PublishOutcome, PublishPolicy,
    Publisher, Serialized, Str, nonzero, subscriber,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Builder;
use tokio::sync::Mutex;

use bare_queue::BarePublish;
use common::{Order, Wire, connected};

#[subscriber("otel.orders")]
async fn consume(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("otel.drops")]
async fn reject(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::drop()
}

/// What the panicking handler reads its telemetry through.
struct Telemetry {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
}

/// Publishes the in-flight gauge as it reads during the delivery, then panics; the drop policy
/// keeps the service alive across the panic.
#[subscriber("otel.panics", on_failure(panic = drop))]
async fn implode(
    order: &Order,
    ctx: &mut Context<'_, (), Telemetry>,
    Out(out): Out<impl Publisher>,
) -> HandlerOutcome {
    let Telemetry { provider, exporter } = ctx.state();
    provider.force_flush().expect("flush failed");
    let in_flight = i64_sum(exporter, "ruststream.messages.in_flight");
    exporter.reset();
    let reading = InFlight {
        deliveries: in_flight,
    };
    out.message(&reading)
        .to("otel.in_flight")
        .publish()
        .await
        .expect("publish failed");
    // The test never publishes u32::MAX, so this always panics; the trailing expression keeps
    // the body typed as HandlerOutcome.
    assert_eq!(order.id, u32::MAX, "handler exploded");
    HandlerOutcome::ack()
}

/// The in-flight gauge as a handler reads it; `None` when nothing recorded it.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct InFlight {
    deliveries: Option<i64>,
}

#[subscriber("otel.requests", reply("otel.confirmations"))]
async fn confirm(order: &Order) -> Order {
    Order { id: order.id }
}

#[subscriber("otel.confirmations")]
async fn settle(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Serializes the tests that touch the process-global OpenTelemetry providers and the global
/// `tracing` subscriber: interleaving them could rebind a global mid-test.
static GLOBAL_PROVIDERS: Mutex<()> = Mutex::const_new(());

/// An `Otel` wired to an in-memory exporter; returns the exporter to read points back.
fn otel_with_memory_exporter() -> (RunningOtel, SdkMeterProvider, InMemoryMetricExporter) {
    let exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let otel = Otel::builder()
        .messaging_system("memory")
        .attach(SdkTracerProvider::builder().build(), meter_provider.clone())
        .start()
        .expect("attached providers start");
    (otel, meter_provider, exporter)
}

/// The total of every u64 sum data point recorded under `name`.
fn u64_sum(exporter: &InMemoryMetricExporter, name: &str) -> u64 {
    exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                sum.data_points().map(SumDataPoint::value).sum::<u64>()
            }
            _ => 0,
        })
        .sum()
}

/// The total of every i64 sum data point recorded under `name` (up-down counters).
fn i64_sum(exporter: &InMemoryMetricExporter, name: &str) -> Option<i64> {
    let values: Vec<i64> = exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .flat_map(|metric| match metric.data() {
            AggregatedMetrics::I64(MetricData::Sum(sum)) => {
                sum.data_points().map(SumDataPoint::value).collect()
            }
            _ => Vec::new(),
        })
        .collect();
    (!values.is_empty()).then(|| values.iter().sum())
}

/// Every value the u64 sum under `name` recorded for the attribute `key`, one per data point
/// that carries it.
fn sum_attr_values(exporter: &InMemoryMetricExporter, name: &str, key: &str) -> Vec<String> {
    exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .flat_map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .flat_map(|point| {
                    point
                        .attributes()
                        .filter(|kv| kv.key.as_str() == key)
                        .map(|kv| kv.value.to_string())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

/// The bucket boundaries of every point of the f64 histogram `name`, with the point's count.
fn f64_histogram_bounds(exporter: &InMemoryMetricExporter, name: &str) -> Vec<(u64, Vec<f64>)> {
    exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .flat_map(|metric| match metric.data() {
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|point| (point.count(), point.bounds().collect()))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

/// How many points were recorded under the histogram `name`.
fn histogram_count(exporter: &InMemoryMetricExporter, name: &str) -> u64 {
    exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .map(|metric| match metric.data() {
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(HistogramDataPoint::count)
                .sum::<u64>(),
            _ => 0,
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consume_layer_records_per_delivery_metrics() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(consume).include(reject));

    let tb = TestApp::start(app).await.expect("harness start failed");
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 7 })
        .to("otel.orders")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 8 })
        .to("otel.drops")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("otel.orders")
        .assert_called_once();
    tb.broker::<MemoryBroker>()
        .subscriber("otel.drops")
        .assert_called_once();

    provider.force_flush().expect("flush failed");
    assert_eq!(u64_sum(&exporter, "messaging.client.consumed.messages"), 2);
    assert_eq!(u64_sum(&exporter, "ruststream.messages.processed"), 2);
    assert_eq!(histogram_count(&exporter, "messaging.process.duration"), 2);
    assert_eq!(
        u64_sum(&exporter, "ruststream.messages.decode_failures"),
        0,
        "cleanly decoded deliveries must not count as decode failures",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undecodable_payload_bumps_the_decode_failure_counter() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(consume));

    let tb = TestApp::start(app).await.expect("harness start failed");
    tb.broker::<MemoryBroker>()
        .message(&Wire::of(b"not json"))
        .to("otel.orders")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("otel.orders")
        .assert_called_once()
        .assert_last_failed_to_decode();

    provider.force_flush().expect("flush failed");
    assert_eq!(
        u64_sum(&exporter, "ruststream.messages.decode_failures"),
        1,
        "the rejected payload must be counted as a decode failure",
    );
}

/// Every point of the u64 gauge `name` as its `state` attribute and its value, ordered by state.
fn state_gauge(exporter: &InMemoryMetricExporter, name: &str) -> Vec<(String, u64)> {
    let mut points: Vec<_> = exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .flat_map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
                .data_points()
                .flat_map(|point| {
                    point
                        .attributes()
                        .filter(|kv| kv.key.as_str() == "state")
                        .map(|kv| (kv.value.to_string(), point.value()))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect();
    points.sort();
    points
}

/// The gauge points of a service in `state`: that state reads 1 and the other three 0.
fn only_state(state: &str) -> Vec<(String, u64)> {
    ["failed", "running", "shutting_down", "stopped"]
        .map(|name| (name.to_owned(), u64::from(name == state)))
        .into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn init_installs_globals_and_shutdown_returns() {
    let _globals = GLOBAL_PROVIDERS.lock().await;
    // Building the exporters performs no I/O, so a dead endpoint only shows up when flushing;
    // the test asserts init and shutdown return rather than hang. The bridge-less form runs
    // first inside the same test, keeping the single try_init deterministic.
    let quiet = Otel::builder()
        .tracing_bridge(false)
        .stamp_publish_time(false)
        .otlp_endpoint("http://127.0.0.1:1")
        .init()
        .expect("bridge-less init failed");
    let propagated = global::get_text_map_propagator(|propagator| {
        propagator.fields().map(str::to_owned).collect::<Vec<_>>()
    });
    assert!(
        propagated.iter().any(|field| field == "traceparent"),
        "init must install the W3C propagator: {propagated:?}",
    );
    assert!(
        global::tracer("probe")
            .start("probe")
            .span_context()
            .is_valid(),
        "init must install the tracer provider",
    );
    // A global meter is opaque, so the probe is a callback that only an installed provider runs
    // when the integration's shutdown flushes it.
    let collected = Arc::new(AtomicBool::new(false));
    let probe = Arc::clone(&collected);
    let _gauge = global::meter("probe")
        .u64_observable_gauge("otel.globals.probe")
        .with_callback(move |_| probe.store(true, Ordering::SeqCst))
        .build();
    let _ = quiet.shutdown().await;
    assert!(
        collected.load(Ordering::SeqCst),
        "init must install the meter provider",
    );

    let bridged = Otel::builder()
        .service_name("otel-test")
        .otlp_endpoint("http://127.0.0.1:1")
        .messaging_system("memory")
        .attribute("deployment.environment", "test")
        .init()
        .expect("init failed");
    let _ = bridged.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_handler_does_not_leak_the_in_flight_gauge() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let telemetry = Telemetry {
        provider: provider.clone(),
        exporter: exporter.clone(),
    };
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(telemetry))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(implode).out(DefaultSlot, MemoryPublish)
        });

    let tb = TestApp::start(app).await.expect("harness start failed");
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 1 })
        .to("otel.panics")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("otel.panics")
        .assert_called_once()
        .panicked();
    tb.broker::<MemoryBroker>()
        .published::<InFlight>("otel.in_flight")
        .assert_called_once()
        .with(&InFlight {
            deliveries: Some(1),
        });

    provider.force_flush().expect("flush failed");
    assert_eq!(
        i64_sum(&exporter, "ruststream.messages.in_flight"),
        Some(0),
        "a panic caught by the failure policy must still balance the in-flight gauge",
    );
    assert_eq!(
        u64_sum(&exporter, "ruststream.messages.panics"),
        1,
        "the unwound handler must bump the panic counter exactly once",
    );
}

/// Refuses every publish of the app.
#[derive(Clone)]
struct Refuses;

impl PublishLayer for Refuses {
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        _out: &'a mut OutgoingView<'_>,
        _next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a {
        ready(Err(io::Error::other("refused").into()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_publish_keeps_error_type_low_cardinality() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .publish_layer(Refuses)
        .publish_layer(otel.publish_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(confirm));
    let tb = TestApp::start(app).await.expect("harness start failed");

    tb.message(&Order { id: 5 })
        .to("otel.requests")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("otel.requests")
        .assert_called_once();

    provider.force_flush().expect("flush failed");
    let errors = sum_attr_values(&exporter, "messaging.client.sent.messages", "error.type");
    assert!(
        !errors.is_empty(),
        "the failed reply must be counted with its error class",
    );
    assert!(
        errors.iter().all(|value| value == "_OTHER"),
        "error.type must be a bounded class, not the raw error text (a fresh time series per \
         distinct failure): got {errors:?}",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_flushes_metrics_even_when_the_tracer_fails() {
    let exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let tracer_provider = SdkTracerProvider::builder().build();
    // A second shutdown on the shared inner state errors, which is exactly the failure the
    // meter's flush must survive.
    tracer_provider
        .shutdown()
        .expect("the first tracer shutdown succeeds");
    let telemetry = Otel::builder()
        .attach(tracer_provider, meter_provider.clone())
        .start()
        .expect("attached providers start");

    meter_provider
        .meter("probe")
        .u64_counter("otel.shutdown.probe")
        .build()
        .add(1, &[]);

    assert!(
        telemetry.shutdown().await.is_err(),
        "the poisoned tracer provider must surface its shutdown error",
    );
    assert_eq!(
        u64_sum(&exporter, "otel.shutdown.probe"),
        1,
        "a failing tracer shutdown must not skip the meter flush",
    );
}

// The subject IS the running app: the health gauge is fed from `RunningApp::health`, which only
// the started form hands out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_layer_records_per_publish_metrics_and_queue_time() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    // The reply is read back off the publish log, so the broker keeps what it published.
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(64)));
    let publisher = broker.publisher();
    let observer = connected(&broker).await;
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .publish_layer(otel.publish_layer())
        .with_broker(broker, |b| b.include(confirm));

    let running = app.start().await.expect("startup failed");
    publisher
        .message(&Order { id: 3 })
        .to("otel.requests")
        .publish()
        .await
        .expect("publish failed");

    let confirmed =
        expect_published(&observer, "otel.confirmations", 1, Duration::from_secs(5)).await;
    assert_eq!(confirmed.len(), 1, "the reply must be published");
    assert!(
        confirmed[0]
            .headers()
            .get_str(PUBLISH_TIME_HEADER)
            .is_some(),
        "the publish layer must stamp the publish-time header",
    );

    otel.observe_health(running.health());
    provider.force_flush().expect("flush failed");
    assert_eq!(
        state_gauge(&exporter, "ruststream.app.state"),
        only_state("running"),
    );
    exporter.reset();
    running.shutdown().await.expect("graceful shutdown failed");
    provider.force_flush().expect("flush failed");
    assert_eq!(
        state_gauge(&exporter, "ruststream.app.state"),
        only_state("stopped"),
    );
    assert_eq!(u64_sum(&exporter, "messaging.client.sent.messages"), 1);
    assert_eq!(
        histogram_count(&exporter, "messaging.client.operation.duration"),
        1
    );
}

// Queue time is measured in seconds, and a stamped delivery on one process lands in
// milliseconds: under the SDK's default boundaries (0, 5, 10, 25, ..) every sample falls into
// the first bucket and a p99 reads as seconds of lag that never happened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_time_is_bucketed_like_the_other_durations() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .publish_layer(otel.publish_layer())
        .with_broker(MemoryBroker::new(), |b| b.include(confirm).include(settle));

    let tb = TestApp::start(app).await.expect("harness start failed");
    tb.message(&Order { id: 5 })
        .to("otel.requests")
        .publish()
        .await
        .expect("publish failed");
    tb.broker::<MemoryBroker>()
        .subscriber("otel.confirmations")
        .assert_called(1);
    tb.shutdown().await.expect("graceful shutdown failed");

    provider.force_flush().expect("flush failed");
    let queue_time = f64_histogram_bounds(&exporter, "ruststream.message.queue_time");
    let process = f64_histogram_bounds(&exporter, "messaging.process.duration");
    assert!(
        queue_time.iter().any(|(count, _)| *count > 0),
        "the stamped reply must record a queue time: {queue_time:?}",
    );
    let (_, expected) = process.first().expect("a process duration was recorded");
    for (_, bounds) in &queue_time {
        assert_eq!(
            bounds, expected,
            "queue time must share the semantic-convention duration buckets",
        );
    }
}

/// Drives `rounds` request/reply rounds through the harness: each one a delivery to `confirm`
/// and the reply it publishes.
async fn request_rounds(tb: &TestApp<()>, rounds: u32) {
    for id in 0..rounds {
        tb.message(&Order { id })
            .to("otel.requests")
            .publish()
            .await
            .expect("publish failed");
    }
}

/// The allocations this thread makes over 32 request/reply rounds of `app`, after a warm-up that
/// pays every first time: the SDK's tracker per attribute set, the harness's buffers, and the
/// thread's encode buffer grown to the widest payload the counted rounds publish.
///
/// Every task runs on this thread's own runtime, so the count holds the whole dispatch and the
/// tests the harness runs beside this one do not enter it.
fn steady_allocations<A: App<State = ()>>(app: A) -> u64 {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime builds");
    let tb = runtime
        .block_on(TestApp::start(app))
        .expect("harness start failed");
    runtime.block_on(request_rounds(&tb, 32));
    let counted = measure(|| runtime.block_on(request_rounds(&tb, 32)));
    runtime
        .block_on(tb.shutdown())
        .expect("graceful shutdown failed");
    counted.count_total
}

/// The dispatch metrics cost a delivery and its reply no allocation: the attribute sets are built
/// once per destination and reused, so a service with the layers allocates exactly what one
/// without them does.
#[test]
fn the_dispatch_metrics_allocate_nothing_per_message() {
    // A tracing subscriber `init()` installs between the two counts would give one of them the
    // events the other did not format.
    let _globals = GLOBAL_PROVIDERS.blocking_lock();
    let exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter)
        .build();
    // The publish-time stamp is a header the message carries, data the broker sends, so it
    // stays out of a count of what recording costs.
    let otel = Otel::builder()
        .messaging_system("memory")
        .stamp_publish_time(false)
        .attach(SdkTracerProvider::builder().build(), meter_provider)
        .start()
        .expect("attached providers start");

    let bare = steady_allocations(
        RustStream::new(AppInfo::new("svc", "0.1.0"))
            .with_broker(MemoryBroker::new(), |b| b.include(confirm)),
    );
    let recorded = steady_allocations(
        RustStream::new(AppInfo::new("svc", "0.1.0"))
            .layer(otel.consume_layer())
            .publish_layer(otel.publish_layer())
            .with_broker(MemoryBroker::new(), |b| b.include(confirm)),
    );
    assert_eq!(
        recorded, bare,
        "32 recorded rounds allocate {recorded} times, the same rounds unrecorded {bare}",
    );
}

/// Answers on the destination the request names in its `x-tenant` header, so a test can publish
/// to as many destinations as it likes.
#[derive(Clone)]
struct ToTenant;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ToTenant {
    type Destination = Names;

    fn apply(
        &self,
        out: &mut OutgoingView<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(Ok(tenant)) = cx.headers().get_shared("x-tenant").map(Str::try_from) {
            out.set_name(tenant);
        }
    }
}

#[subscriber("otel.tenants", reply("otel.answers"))]
async fn answer(order: &Order) -> Order {
    Order { id: order.id }
}

/// Publishes one request answered on `tenant`.
async fn tenant_request(tb: &TestApp<()>, tenant: &str) {
    let mut headers = HeaderMap::new();
    headers.insert("x-tenant", tenant.to_owned());
    tb.message(&Order { id: 1 })
        .to("otel.tenants")
        .with_headers(headers)
        .publish()
        .await
        .expect("publish failed");
}

/// Drives `rounds` deliveries to `consume`.
async fn order_rounds(tb: &TestApp<()>, rounds: u32) {
    for id in 0..rounds {
        tb.message(&Order { id })
            .to("otel.orders")
            .publish()
            .await
            .expect("publish failed");
    }
}

/// The allocations this thread makes over 32 answers to one destination and over 32 deliveries
/// to one subscription, both named only after 2,500 other destinations were answered.
fn allocations_past_many_destinations<A: App<State = ()>>(app: A) -> (u64, u64) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime builds");
    let tb = runtime
        .block_on(TestApp::start(app))
        .expect("harness start failed");
    runtime.block_on(async {
        for tenant in 0..2_500 {
            tenant_request(&tb, &format!("tenant.{tenant}")).await;
        }
        for _ in 0..8 {
            tenant_request(&tb, "tenant.late").await;
        }
        order_rounds(&tb, 32).await;
    });
    let answers = measure(|| {
        runtime.block_on(async {
            for _ in 0..32 {
                tenant_request(&tb, "tenant.late").await;
            }
        });
    });
    let deliveries = measure(|| runtime.block_on(order_rounds(&tb, 32)));
    runtime
        .block_on(tb.shutdown())
        .expect("graceful shutdown failed");
    (answers.count_total, deliveries.count_total)
}

/// Past the destinations the layers keep attribute sets for, a message builds only what it
/// records: its destination, the shared set, and the one set its outcome adds.
#[test]
fn a_destination_past_the_kept_ones_builds_only_what_it_records() {
    let _globals = GLOBAL_PROVIDERS.blocking_lock();
    // The SDK's own limit sits above the layers', so its overflow series stays out of the count.
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(InMemoryMetricExporter::default())
        .with_view(|_: &Instrument| Stream::builder().with_cardinality_limit(8_192).build().ok())
        .build();
    let otel = Otel::builder()
        .messaging_system("memory")
        .stamp_publish_time(false)
        .attach(SdkTracerProvider::builder().build(), meter_provider)
        .start()
        .expect("attached providers start");

    let (bare_answers, bare_deliveries) = allocations_past_many_destinations(
        RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out_reply(MemoryPublish)
                .transform(ToTenant)
                .include(consume)
        }),
    );
    let (answers, deliveries) = allocations_past_many_destinations(
        RustStream::new(AppInfo::new("svc", "0.1.0"))
            .layer(otel.consume_layer())
            .publish_layer(otel.publish_layer())
            .with_broker(MemoryBroker::new(), |b| {
                b.include(answer)
                    .out_reply(MemoryPublish)
                    .transform(ToTenant)
                    .include(consume)
            }),
    );
    assert_eq!(
        answers - bare_answers,
        3 * 32,
        "an answer to an uncached destination allocates its name, the shared set and the payload \
         set",
    );
    assert_eq!(
        deliveries - bare_deliveries,
        3 * 32,
        "a delivery to an uncached subscription allocates its name, the shared set and the \
         outcome set",
    );
}

/// One publisher for queues with headers and without: the `bare.` names have none.
#[derive(Clone)]
struct ByName(MemoryPublisher);

impl Publisher for ByName {
    type Payload = <MemoryPublisher as Publisher>::Payload;
    type Error = <MemoryPublisher as Publisher>::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.0.send(msg, options, by).await
    }

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }
}

#[derive(Clone, Copy)]
struct ByNamePolicy;

impl PublishPolicy<ConnectedMemoryBroker> for ByNamePolicy {
    type Live = ByName;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(ByName(connected.publisher())))
    }
}

#[subscriber("otel.stamp.in", reply("otel.stamp.out"))]
async fn relay(order: &Order) -> Order {
    order.clone()
}

#[subscriber("otel.stamp.bare.in", reply("bare.otel.stamp.out"))]
async fn relay_bare(order: &Order) -> Order {
    order.clone()
}

/// A reply that carries its own bytes.
#[derive(Outgoing, Serialized)]
struct Export(Vec<u8>);

#[subscriber("otel.ready.in", reply("otel.ready.out"))]
async fn export(order: &Order) -> Export {
    Export(order.id.to_string().into_bytes())
}

#[subscriber("otel.ready.bare.in", reply("bare.otel.ready.out"))]
async fn export_bare(order: &Order) -> Export {
    Export(order.id.to_string().into_bytes())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_layer_stamps_and_counts_a_reply_with_ready_bytes() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .publish_layer(otel.publish_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export)
                .include(export_bare)
                .out_reply(BarePublish)
        });

    let tb = TestApp::start(app).await.expect("harness start failed");
    for name in ["otel.ready.in", "otel.ready.bare.in"] {
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 1 })
            .to(name)
            .publish()
            .await
            .expect("publish failed");
    }

    assert!(
        stamp_of(&tb, "otel.ready.out").is_some(),
        "a reply with headers carries the publish time",
    );
    let bare = tb
        .broker::<MemoryBroker>()
        .published::<Order>("bare.otel.ready.out")
        .assert_called_once();
    assert!(
        bare.messages()[0].headers().is_empty(),
        "a reply without headers arrives without them",
    );
    provider.force_flush().expect("flush failed");
    assert_eq!(
        u64_sum(&exporter, "messaging.client.sent.messages"),
        2,
        "both replies are counted",
    );
}

/// The publish time stamped on the one reply published to `name`.
fn stamp_of(tb: &TestApp<()>, name: &str) -> Option<String> {
    let published = tb
        .broker::<MemoryBroker>()
        .published::<Order>(name)
        .assert_called_once();
    published.messages()[0]
        .headers()
        .get_str(PUBLISH_TIME_HEADER)
        .map(str::to_owned)
}

/// Sends one order to each relay, then checks both replies are counted and only the one whose
/// envelope has headers is stamped.
async fn assert_stamps_where_carried(
    tb: &TestApp<()>,
    provider: &SdkMeterProvider,
    exporter: &InMemoryMetricExporter,
) {
    for name in ["otel.stamp.in", "otel.stamp.bare.in"] {
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 1 })
            .to(name)
            .publish()
            .await
            .expect("publish failed");
    }

    assert!(
        stamp_of(tb, "otel.stamp.out").is_some(),
        "a reply with headers carries the publish time",
    );
    assert_eq!(
        stamp_of(tb, "bare.otel.stamp.out"),
        None,
        "a reply without headers leaves as it is",
    );
    provider.force_flush().expect("flush failed");
    assert_eq!(
        u64_sum(exporter, "messaging.client.sent.messages"),
        2,
        "both replies are counted",
    );
    assert_eq!(
        sum_attr_values(exporter, "messaging.client.sent.messages", "error.type"),
        Vec::<String>::new(),
        "neither reply was refused",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_layer_stamps_only_a_queue_with_headers() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .publish_layer(otel.publish_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(relay)
                .out_reply(MemoryPublish)
                .include(relay_bare)
                .out_reply(BarePublish)
        });

    let tb = TestApp::start(app).await.expect("harness start failed");
    assert_stamps_where_carried(&tb, &provider, &exporter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_layer_stamps_by_what_the_publisher_answers_for_the_name() {
    let (otel, provider, exporter) = otel_with_memory_exporter();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .publish_layer(otel.publish_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(relay)
                .out_reply(ByNamePolicy)
                .include(relay_bare)
                .out_reply(ByNamePolicy)
        });

    let tb = TestApp::start(app).await.expect("harness start failed");
    assert_stamps_where_carried(&tb, &provider, &exporter).await;
}
