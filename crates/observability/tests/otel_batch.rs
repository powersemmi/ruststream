//! The batch-size histogram, recorded by the batch dispatch rather than a layer. It binds to the
//! meter of the first OpenTelemetry integration the process starts, so the test owns its process.

#[path = "../../runtime/tests/support/common.rs"]
mod common;

use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use opentelemetry_sdk::trace::SdkTracerProvider;
use ruststream::memory::{MemoryBroker, MemoryPosition, Retaining, Retention};
use ruststream::otel::Otel;
use ruststream::runtime::{AppInfo, HandlerOutcome, PublishExt, RustStream, SubscriberSettings};
use ruststream::testing::TestApp;
use ruststream::{nonzero, subscriber};

use common::Order;

/// Every point of the u64 histogram `name`: its count, its value total, and the
/// `messaging.destination.name` attribute when the point carries one.
fn u64_histogram_points(
    exporter: &InMemoryMetricExporter,
    name: &str,
) -> Vec<(u64, u64, Option<String>)> {
    exporter
        .get_finished_metrics()
        .expect("exporter drained")
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .flat_map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|point| {
                    let destination = point
                        .attributes()
                        .find(|kv| kv.key.as_str() == "messaging.destination.name")
                        .map(|kv| kv.value.to_string());
                    (point.count(), point.sum(), destination)
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

#[subscriber("otel.batches")]
async fn absorb(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_dispatch_records_the_batch_size_histogram() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    // Batch handlers bypass the per-message layer, so the batch-size histogram binds to the
    // meter of the first integration the process starts: this one.
    let _telemetry = Otel::builder()
        .attach(SdkTracerProvider::builder().build(), provider.clone())
        .start()
        .expect("attached providers start");

    // Three orders wait in the log before the subscription opens, so they arrive as one batch.
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(8)));
    let seed = broker.publisher();
    for id in 0..3u32 {
        seed.message(&Order { id })
            .to("otel.batches")
            .publish()
            .await
            .expect("publish failed");
    }
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(broker, |b| {
        b.include(absorb.batch(nonzero!(8)).start_at(MemoryPosition::start()))
    });
    let tb = TestApp::start(app).await.expect("startup failed");
    tb.settle().await.expect("the replayed batch settles");
    tb.broker::<MemoryBroker<Retaining>>()
        .subscriber("otel.batches")
        .assert_batch_sizes(&[3]);
    tb.shutdown().await.expect("graceful shutdown failed");

    provider.force_flush().expect("flush failed");
    let points = u64_histogram_points(&exporter, "ruststream.batch.size");
    assert_eq!(
        points,
        [(1, 3, Some("otel.batches".to_owned()))],
        "one batch of three",
    );
}
