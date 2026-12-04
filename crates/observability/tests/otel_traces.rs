//! Trace continuity across hops: the consumer span `OpenTelemetry::consume_layer` opens is
//! exported by the `tracing-opentelemetry` bridge as a child of the delivery's trace context, and
//! a message relayed onward joins the same trace.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

#[path = "../../runtime/tests/support/common.rs"]
mod common;

use std::sync::OnceLock;

use opentelemetry::trace::{SpanId, TraceId, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use ruststream::memory::prelude::*;
use ruststream::otel::OpenTelemetry;
use ruststream::testing::TestApp;
use tracing::subscriber::set_global_default;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry;

use common::{Req, Resp};

/// The trace a delivery arrives with: trace `4bf9..`, sent by span `00f0..`.
const UPSTREAM: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[subscriber("in", reply("out"))]
async fn relay(req: &Req) -> Resp {
    Resp { n: req.n }
}

#[subscriber("out")]
async fn receive(resp: &Resp) -> HandlerOutcome {
    let _ = resp.n;
    HandlerOutcome::ack()
}

/// The span bridge every test of this binary exports through. `tracing` caches whether a
/// callsite is enabled process-wide, so a subscriber scoped to one test thread would race the
/// others: the bridge is the process's global subscriber, which is why this binary is its own.
fn spans() -> (&'static SdkTracerProvider, &'static InMemorySpanExporter) {
    static BRIDGE: OnceLock<(SdkTracerProvider, InMemorySpanExporter)> = OnceLock::new();
    let (provider, exporter) = BRIDGE.get_or_init(|| {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        set_global_default(
            registry().with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test"))),
        )
        .expect("this binary installs the only global subscriber");
        (provider, exporter)
    });
    (provider, exporter)
}

/// Relays one request carrying `traceparent` (if any) through the app and returns every span
/// exported so far.
async fn relay_one(traceparent: Option<&str>) -> Vec<SpanData> {
    let (provider, exporter) = spans();
    let otel = OpenTelemetry::new();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(relay)
                .out_reply(Publish)
                .transform(otel.propagation())
                .include(receive)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    let mut headers = HeaderMap::new();
    if let Some(traceparent) = traceparent {
        headers.insert("traceparent", traceparent.to_owned());
    }
    tb.message(&Req { n: 1 })
        .with_headers(headers)
        .to("in")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber("out")
        .assert_called_once()
        .with(&Resp { n: 1 });

    provider.force_flush().expect("flush");
    exporter.get_finished_spans().expect("finished spans")
}

/// Whether `span` is the consumer span of the subscription `name`.
fn consumes(span: &SpanData, name: &str) -> bool {
    span.attributes
        .iter()
        .any(|kv| kv.key.as_str() == "subscription" && kv.value.as_str() == name)
}

/// The consumer span of `name` whose parent is `parent`.
fn child_of<'a>(spans: &'a [SpanData], name: &str, parent: SpanId) -> &'a SpanData {
    spans
        .iter()
        .find(|span| consumes(span, name) && span.parent_span_id == parent)
        .unwrap_or_else(|| panic!("no `{name}` span is a child of {parent} among {spans:#?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relayed_message_stays_in_the_trace_it_arrived_with() {
    let upstream_trace = TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").expect("hex");
    let upstream_span = SpanId::from_hex("00f067aa0ba902b7").expect("hex");

    let spans = relay_one(Some(UPSTREAM)).await;

    // The first hop is a child of the span that sent the delivery, in its trace.
    let hop = child_of(&spans, "in", upstream_span);
    assert_eq!(hop.span_context.trace_id(), upstream_trace);
    // The hop it relays to is a child of the relaying handler's span, in the same trace.
    let next = child_of(&spans, "out", hop.span_context.span_id());
    assert_eq!(next.span_context.trace_id(), upstream_trace);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untraced_delivery_starts_the_trace_its_relay_joins() {
    let spans = relay_one(None).await;

    // With no trace on the delivery the first hop is a root; the next hop joins its trace.
    let hop = child_of(&spans, "in", SpanId::INVALID);
    let next = child_of(&spans, "out", hop.span_context.span_id());
    assert_eq!(next.span_context.trace_id(), hop.span_context.trace_id());
}
