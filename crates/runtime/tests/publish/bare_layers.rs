//! Publish layers that write no header: they serve a queue whose envelope holds none, and stack
//! with the layers that do write headers.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishLayer, PublishNext,
    PublishPipeline,
};
use ruststream::testing::TestApp;
use ruststream::{Deserialized, Serialized, nonzero};

use crate::bare_queue::BarePublish;
use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;

const DELAY: Duration = Duration::from_secs(5);

/// Appends its byte to the payload, so the bytes spell the layers in the order they ran.
#[derive(Clone)]
struct Frame(u8);

impl BarePublishLayer for Frame {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.payload_mut().extend_from_slice(&[self.0]);
        next.run(out).await
    }
}

/// Appends its byte to the payload and writes a header.
#[derive(Clone)]
struct Signed(u8);

impl PublishLayer for Signed {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.payload_mut().extend_from_slice(&[self.0]);
        out.headers_mut().insert("x-signed", "yes");
        next.run(out).await
    }
}

/// The raw bytes of a delivery.
#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// What a test publishes: the bytes as they are.
#[derive(Outgoing, Serialized)]
struct Pushed(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Order)]
struct Forwarded;

#[subscriber("framed.requests", reply("framed.receipts"))]
async fn answer(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("framed.batch", reply("framed.batch.receipts"))]
async fn answer_batch(orders: &[Order]) -> Vec<Receipt> {
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[subscriber("framed.forward")]
async fn forward(order: &Order, Out(out): Out<impl Publisher, Forwarded>) -> HandlerOutcome {
    match out
        .message(&Order { id: order.id })
        .to("framed.forwarded")
        .publish()
        .await
    {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// Asks for the delivery back until the framed copy arrives.
#[subscriber(Queue { name: "framed.again" })]
async fn again(job: &Job<'_>) -> HandlerOutcome {
    if job.0.ends_with(b"a") {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::retry_after(DELAY)
    }
}

async fn send<S: Send + Sync + 'static>(tb: &TestApp<S>, to: &str) {
    tb.message(&Order { id: 7 })
        .to(to)
        .publish()
        .await
        .expect("publish failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stack_of_bare_and_header_layers_runs_every_layer_in_order() {
    let app = RustStream::new(AppInfo::new("framed", "0.1.0"))
        .publish_layer(Frame(b'a'))
        .publish_layer(Signed(b'b'))
        .publish_layer(Frame(b'c'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).include(forward).out(Forwarded, Publish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "framed.requests").await;
    send(&tb, "framed.forward").await;

    let broker = tb.broker::<MemoryBroker>();
    for name in ["framed.receipts", "framed.forwarded"] {
        let sent = broker
            .published::<Order>(name)
            .assert_called_once()
            .with_raw(br#"{"id":7}cba"#);
        assert_eq!(
            sent.messages()[0].headers().get_str("x-signed"),
            Some("yes")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn bare_layers_serve_every_publish_over_an_envelope_with_no_headers() {
    let app = RustStream::new(AppInfo::new("framed-bare", "0.1.0"))
        .publish_layer(Frame(b'a'))
        .publish_layer(Frame(b'b'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out(Reply, BarePublish)
                .include(answer_batch.batch(nonzero!(8)))
                .out(Reply, BarePublish)
                .include(forward)
                .out(Forwarded, BarePublish)
                .include(again)
                .out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for to in ["framed.requests", "framed.batch", "framed.forward"] {
        send(&tb, to).await;
    }
    tb.message(&Pushed(b"job".to_vec()))
        .to("framed.again")
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("settle failed");
    tb.advance(DELAY).await.expect("advance failed");

    let broker = tb.broker::<MemoryBroker>();
    for name in [
        "framed.receipts",
        "framed.batch.receipts",
        "framed.forwarded",
    ] {
        let sent = broker
            .published::<Order>(name)
            .assert_called_once()
            .with_raw(br#"{"id":7}ba"#);
        assert!(sent.messages()[0].headers().is_empty(), "{name}");
    }
    // The test's own publish, then the copy.
    let copies = broker.published::<Order>("framed.again");
    let copy = copies.messages().last().expect("the copy was sent");
    assert_eq!(copy.payload(), b"jobba");
    assert!(copy.headers().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_layer_goes_on_the_app_and_on_a_router() {
    let app = RustStream::new(AppInfo::new("framed-router", "0.1.0"))
        .publish_layer(Frame(b'a'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::new()
                    .publish_layer(Frame(b'r'))
                    .include(answer)
                    .out(Reply, BarePublish)
                    .build(),
            )
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "framed.requests").await;

    tb.broker::<MemoryBroker>()
        .published::<Order>("framed.receipts")
        .assert_called_once()
        .with_raw(br#"{"id":7}ra"#);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_layer_stays_on_its_router_beside_queues_without_headers() {
    let app = RustStream::new(AppInfo::new("framed-headered-router", "0.1.0"))
        .publish_layer(Frame(b'a'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::new()
                    .publish_layer(Signed(b's'))
                    .include(answer)
                    .build(),
            )
            .include(answer_batch.batch(nonzero!(8)))
            .out(Reply, BarePublish)
            .include(forward)
            .out(Forwarded, BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for to in ["framed.requests", "framed.batch", "framed.forward"] {
        send(&tb, to).await;
    }
    tb.settle().await.expect("settle failed");

    let broker = tb.broker::<MemoryBroker>();
    let signed = broker
        .published::<Order>("framed.receipts")
        .assert_called_once()
        .with_raw(br#"{"id":7}sa"#);
    let signature = signed.messages()[0].headers().get_str("x-signed");
    assert_eq!(signature, Some("yes"));
    for name in ["framed.batch.receipts", "framed.forwarded"] {
        let sent = broker
            .published::<Order>(name)
            .assert_called_once()
            .with_raw(br#"{"id":7}a"#);
        assert!(sent.messages()[0].headers().is_empty(), "{name}");
    }
}
