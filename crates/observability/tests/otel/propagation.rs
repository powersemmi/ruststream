//! End-to-end W3C trace context propagation: the consume layer stamps the consumer span and the
//! publish layer carries it onto the reply.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::bare_queue::BarePublish;
use crate::common;

use common::{Req, Resp};
use std::future::ready;

use opentelemetry::Context as OtelContext;
use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::{SpanContext, TraceContextExt};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};
use ruststream::otel::OpenTelemetry;
use ruststream::runtime::for_batch;
use ruststream::testing::TestApp;
use ruststream::{FromFramework, OutgoingFor, PairError, PublishOutcome};

#[subscriber("in", reply("out"))]
async fn echo(req: &Req) -> Resp {
    Resp { n: req.n }
}

/// The far end of the reply channel: it proves the stamped reply is deliverable, while the
/// header itself is read off the broker's publish log.
#[subscriber("out")]
async fn capture(resp: &Resp) -> HandlerOutcome {
    let _ = resp.n;
    HandlerOutcome::ack()
}

/// Parses a `traceparent` header value through the SDK propagator, the way a downstream service
/// would, and returns the span context it names.
fn parse_traceparent(header: &str) -> SpanContext {
    struct Single<'a>(&'a str);
    impl Extractor for Single<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            (key == "traceparent").then_some(self.0)
        }
        fn keys(&self) -> Vec<&str> {
            vec!["traceparent"]
        }
    }
    TraceContextPropagator::new()
        .extract_with_context(&OtelContext::new(), &Single(header))
        .span()
        .span_context()
        .clone()
}

/// Drives one request through the app (`start()` resolves with subscriptions already open, so a
/// single publish lands) and returns the captured reply `traceparent`, parsed.
async fn run_and_capture(incoming: Option<&'static str>) -> SpanContext {
    // --8<-- [start:wiring]
    let otel = OpenTelemetry::new();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        // The consume layer opens a span per delivery and records the consumer's trace context.
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| {
            // The reply wiring propagates the delivery's trace context onto each reply.
            b.include(echo)
                .out_reply(Publish)
                .transform(otel.propagation())
                .include(capture)
        });
    // --8<-- [end:wiring]

    let tb = TestApp::start(app).await.expect("startup failed");

    let mut headers = HeaderMap::new();
    if let Some(tp) = incoming {
        headers.insert("traceparent", tp);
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

    let published = tb.broker::<MemoryBroker>().published::<Resp>("out");
    let header = published
        .messages()
        .first()
        .expect("the reply was published")
        .headers()
        .get_str("traceparent")
        .expect("reply carried a traceparent")
        .to_owned();
    let reply = parse_traceparent(&header);
    assert!(reply.is_valid(), "reply traceparent is valid");
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incoming_trace_continues_onto_the_reply() {
    let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let parsed = parse_traceparent(incoming);

    let reply = run_and_capture(Some(incoming)).await;

    assert_eq!(
        reply.trace_id(),
        parsed.trace_id(),
        "the reply stays in the incoming trace"
    );
    assert_ne!(
        reply.span_id(),
        parsed.span_id(),
        "the reply's parent is the consumer span, not the upstream one"
    );
    assert!(reply.is_sampled());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trace_is_started_when_none_arrives() {
    let reply = run_and_capture(None).await;
    // A fresh, sampled root trace was started for the untraced delivery (`run_and_capture`
    // already asserted the ids are valid, that is, non-zero).
    assert!(reply.is_sampled());
}

const INCOMING: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[subscriber("in.bare", reply("out.bare"))]
async fn echo_bare(req: &Req) -> Resp {
    Resp { n: req.n }
}

#[subscriber("in.batch", reply("out.batch"))]
async fn echo_batch(reqs: &[Req]) -> Vec<Resp> {
    reqs.iter().map(|req| Resp { n: req.n }).collect()
}

/// Sends a traced request to `name`.
async fn send_traced(tb: &TestApp<()>, name: &str) {
    let mut headers = HeaderMap::new();
    headers.insert("traceparent", INCOMING);
    tb.message(&Req { n: 1 })
        .with_headers(headers)
        .to(name)
        .publish()
        .await
        .expect("publish");
}

/// Whether the one reply published to `name` has a `traceparent`, and whether it has any header.
fn reply_headers(tb: &TestApp<()>, name: &str) -> (bool, bool) {
    let published = tb
        .broker::<MemoryBroker>()
        .published::<Resp>(name)
        .assert_called_once();
    let headers = published.messages()[0].headers();
    (headers.contains("traceparent"), !headers.is_empty())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn propagation_writes_only_where_the_reply_has_headers() {
    let otel = OpenTelemetry::new();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(echo)
                .out_reply(Publish)
                .transform(otel.propagation())
                .include(echo_bare)
                .out_reply(BarePublish)
                .transform(otel.propagation())
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send_traced(&tb, "in").await;
    send_traced(&tb, "in.bare").await;

    assert_eq!(
        reply_headers(&tb, "out"),
        (true, true),
        "a reply with headers carries the trace context",
    );
    assert_eq!(
        reply_headers(&tb, "out.bare"),
        (false, false),
        "a reply without headers is delivered as it is",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_reply_without_headers_is_delivered() {
    let otel = OpenTelemetry::new();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(echo_batch.batch(nonzero!(8)))
                .out_reply(BarePublish)
                .batch_transform(for_batch(otel.propagation()))
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send_traced(&tb, "in.batch").await;

    assert_eq!(
        reply_headers(&tb, "out.batch"),
        (false, false),
        "the batch reply leaves without headers",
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

#[subscriber("in.by_name", reply("bare.by_name"))]
async fn echo_bare_name(req: &Req) -> Resp {
    Resp { n: req.n }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn propagation_follows_what_the_publisher_answers_for_the_name() {
    let otel = OpenTelemetry::new();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .layer(otel.consume_layer())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(echo)
                .out_reply(ByNamePolicy)
                .transform(otel.propagation())
                .include(echo_bare_name)
                .out_reply(ByNamePolicy)
                .transform(otel.propagation())
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send_traced(&tb, "in").await;
    send_traced(&tb, "in.by_name").await;

    assert_eq!(
        reply_headers(&tb, "out"),
        (true, true),
        "a name with headers carries the trace context",
    );
    assert_eq!(
        reply_headers(&tb, "bare.by_name"),
        (false, false),
        "a name without headers is answered as it is",
    );
}
