//! A router's own publish layers: what they cover, their order among themselves and against the
//! app's, and what a refusal by one of them looks like.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::future::ready;
use std::io;
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::testing::TestApp;

use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;
use crate::log_capture::Captured;

/// Appends its letter to `x-seen`, so a message shows every layer it passed, in order.
#[derive(Clone)]
struct Tag(&'static str);

impl PublishLayer for Tag {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let seen = format!(
            "{}{}",
            out.headers().get_str("x-seen").unwrap_or_default(),
            self.0
        );
        out.headers_mut().insert("x-seen", seen);
        next.run(out).await
    }
}

/// Refuses every publish.
#[derive(Clone)]
struct Refuses;

impl PublishLayer for Refuses {
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        _out: &'a mut Outgoing<'_>,
        _next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a {
        ready(Err(io::Error::other("refused").into()))
    }
}

const DELAY: Duration = Duration::from_secs(5);

#[derive(OutSlot)]
#[publishes(Order)]
struct Sent;

#[subscriber("layers.requests", reply("layers.receipts"))]
async fn answer(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("layers.batch", reply("layers.batch.receipts"))]
async fn answer_batch(orders: &[Order]) -> Vec<Receipt> {
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[subscriber("layers.inner", reply("layers.inner.receipts"))]
async fn answer_inner(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("layers.outside", reply("layers.outside.receipts"))]
async fn answer_outside(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("layers.forward")]
async fn forward(order: &Order, Out(out): Out<impl Publisher, Sent>) -> HandlerOutcome {
    match out.message(order).to("layers.sent").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// Retries the first delivery; the copy is the one a layer has tagged.
fn once_more(tagged: bool) -> HandlerOutcome {
    if tagged {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::retry_after(DELAY)
    }
}

/// Its copies go through the publisher the mount site names.
#[subscriber(Queue { name: "layers.again" })]
async fn again(_order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    once_more(ctx.headers().get_str("x-seen").is_some())
}

/// Its copies go through the default publisher of the broker.
#[subscriber(Queue { name: "layers.plain" })]
async fn plain(_order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    once_more(ctx.headers().get_str("x-seen").is_some())
}

#[subscriber("layers.spent")]
async fn spent(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

fn covered(tag: &'static str) -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Tag(tag))
        .include(answer)
        .include(answer_batch.batch(nonzero!(8)))
        .include(forward)
        .out(Sent, Publish)
        .include(again)
        .out_retry(Publish)
        .include(plain)
        .include(spent)
        .dead_letter("layers.dead")
        .build()
}

async fn drive(tb: &TestApp<()>, names: &[&str]) {
    for to in names {
        tb.message(&Order { id: 1 })
            .to(*to)
            .publish()
            .await
            .expect("publish");
    }
}

const COVERED: [&str; 6] = [
    "layers.requests",
    "layers.batch",
    "layers.forward",
    "layers.again",
    "layers.plain",
    "layers.spent",
];

fn assert_order_seen(tb: &TestApp<()>, name: &str, seen: &str) {
    tb.broker::<MemoryBroker>()
        .published::<Order>(name)
        .assert_called_once()
        .with_header("x-seen", seen.as_bytes());
}

fn assert_receipt(tb: &TestApp<()>, name: &str, seen: &str) {
    tb.broker::<MemoryBroker>()
        .published::<Receipt>(name)
        .assert_called_once()
        .with_header("x-seen", seen.as_bytes());
}

/// The test's own publish is the first message on the queue, the retry copy the second.
fn assert_copy_seen(tb: &TestApp<()>, name: &str, seen: &str) {
    let published = tb
        .broker::<MemoryBroker>()
        .published::<Order>(name)
        .assert_called(2);
    assert_eq!(
        published.messages()[1].headers().get_str("x-seen"),
        Some(seen),
        "{name}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_router_layer_covers_everything_the_router_publishes() {
    let app = RustStream::new(AppInfo::new("layers-router", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(covered("r")));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &COVERED).await;
    tb.advance(DELAY).await.expect("the copies");

    assert_receipt(&tb, "layers.receipts", "r");
    assert_receipt(&tb, "layers.batch.receipts", "r");
    assert_order_seen(&tb, "layers.sent", "r");
    assert_copy_seen(&tb, "layers.again", "r");
    assert_copy_seen(&tb, "layers.plain", "r");
    assert_order_seen(&tb, "layers.dead", "r");
}

#[tokio::test(start_paused = true)]
async fn the_app_layer_follows_the_router_layer_on_replies_and_skips_the_slots() {
    let app = RustStream::new(AppInfo::new("layers-both", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(covered("r")).include(answer_outside)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &COVERED).await;
    drive(&tb, &["layers.outside"]).await;
    tb.advance(DELAY).await.expect("the copies");

    assert_receipt(&tb, "layers.receipts", "ra");
    assert_receipt(&tb, "layers.batch.receipts", "ra");
    assert_order_seen(&tb, "layers.sent", "r");
    assert_receipt(&tb, "layers.outside.receipts", "a");
}

#[tokio::test(start_paused = true)]
async fn one_layer_on_the_app_and_the_router_runs_twice_where_both_reach() {
    let app = RustStream::new(AppInfo::new("layers-twice", "0.1.0"))
        .publish_layer(Tag("x"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(covered("x")));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.requests", "layers.forward"]).await;

    assert_receipt(&tb, "layers.receipts", "xx");
    assert_order_seen(&tb, "layers.sent", "x");
}

/// The scope's chain carries the app's layers already, so a chain mount runs them once.
#[tokio::test(start_paused = true)]
async fn the_scope_chain_runs_the_app_layer_once() {
    let app = RustStream::new(AppInfo::new("layers-chain", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .include(forward)
                .out(Sent, Publish)
                .include(again)
                .out_retry(Publish)
                .include(plain)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    drive(
        &tb,
        &[
            "layers.requests",
            "layers.forward",
            "layers.again",
            "layers.plain",
        ],
    )
    .await;
    tb.advance(DELAY).await.expect("the copies");

    assert_receipt(&tb, "layers.receipts", "a");
    assert_order_seen(&tb, "layers.sent", "a");
    assert_copy_seen(&tb, "layers.again", "a");
    assert_copy_seen(&tb, "layers.plain", "a");
}

fn two_layers() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Tag("1"))
        .publish_layer(Tag("2"))
        .include(answer)
        .build()
}

#[tokio::test]
async fn the_layer_added_last_runs_first() {
    let app = RustStream::new(AppInfo::new("layers-order", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(two_layers()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.requests"]).await;

    assert_receipt(&tb, "layers.receipts", "21");
}

fn outer() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Tag("o"))
        .include(answer)
        .build()
        .merge(
            Router::new()
                .publish_layer(Tag("i"))
                .include(answer_inner)
                .include(forward)
                .out(Sent, Publish)
                .include(again)
                .out_retry(Publish)
                .build(),
        )
}

/// Replies nest. A slot and a retry copy of the inner router see that router's layers alone.
#[tokio::test(start_paused = true)]
async fn nested_router_layers_run_innermost_first() {
    let app = RustStream::new(AppInfo::new("layers-nested", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(outer()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(
        &tb,
        &[
            "layers.requests",
            "layers.inner",
            "layers.forward",
            "layers.again",
        ],
    )
    .await;
    tb.advance(DELAY).await.expect("the copy");

    assert_receipt(&tb, "layers.receipts", "oa");
    assert_receipt(&tb, "layers.inner.receipts", "ioa");
    assert_order_seen(&tb, "layers.sent", "i");
    assert_copy_seen(&tb, "layers.again", "i");
}

fn refusing() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Refuses)
        .include(answer)
        .include(forward)
        .out(Sent, Publish)
        .build()
}

/// As under an app layer: the request is acknowledged and the log names the lost reply, and the
/// handler with the slot gets the error of its own publish.
#[tokio::test]
async fn a_router_layer_that_refuses_fails_the_publish_it_wraps() {
    let captured = Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("layers-refusing", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(refusing()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.requests", "layers.forward"]).await;

    let broker = tb.broker::<MemoryBroker>();
    broker
        .subscriber("layers.requests")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    broker
        .subscriber("layers.forward")
        .assert_called_once()
        .settled(HandlerOutcome::drop());
    broker.published::<Order>("layers.sent").assert_called(0);
    broker
        .published::<Receipt>("layers.receipts")
        .assert_called(0);
    let lines = captured.lines_with("publishing the message failed; message lost");
    assert_eq!(lines.len(), 1, "{lines:?}");
    for needle in [
        "subscription=layers.requests",
        "destination=layers.receipts",
        "error=refused",
    ] {
        assert!(lines[0].contains(needle), "{needle}: {}", lines[0]);
    }
}
