//! A router's own publish layers: what they cover, their order among themselves and against the
//! app's, and what a refusal by one of them looks like.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::Bytes;
use ruststream::memory::prelude::*;
use ruststream::runtime::{
    Outgoing, PipelinePublishError, PublishLayer, PublishNext, PublishPipeline,
};
use ruststream::testing::TestApp;

use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;
use crate::dispatch::error::DownPublish;
use crate::dispatch::failed_message::ConsumingDownPublish;
use crate::log_capture::Captured;
use crate::retry::envelope::BarePublish;

/// A reply that already holds its bytes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "layers.ready.receipts")]
struct Ready(Vec<u8>);

/// Appends its letter to `x-seen`, so a message shows every layer it passed, in order.
#[derive(Clone)]
pub(crate) struct Tag(pub(crate) &'static str);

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

pub(crate) async fn drive<State: Send + Sync + 'static>(tb: &TestApp<State>, names: &[&str]) {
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
    assert_copy_seen(&tb, "layers.again", "ra");
    assert_copy_seen(&tb, "layers.plain", "ra");
    assert_order_seen(&tb, "layers.dead", "ra");
}

/// A router with no layers of its own hands the app's to its copies and dead letters all the same.
#[tokio::test(start_paused = true)]
async fn the_app_layer_alone_reaches_the_copies_of_a_router_without_layers() {
    let app = RustStream::new(AppInfo::new("layers-app", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(uncovered()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.again", "layers.plain", "layers.spent"]).await;
    tb.advance(DELAY).await.expect("the copies");

    assert_copy_seen(&tb, "layers.again", "a");
    assert_copy_seen(&tb, "layers.plain", "a");
    assert_order_seen(&tb, "layers.dead", "a");
}

fn uncovered() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(again)
        .out_retry(Publish)
        .include(plain)
        .include(spent)
        .dead_letter("layers.dead")
        .build()
}

#[tokio::test(start_paused = true)]
async fn one_layer_on_the_app_and_the_router_runs_twice_where_both_reach() {
    let app = RustStream::new(AppInfo::new("layers-twice", "0.1.0"))
        .publish_layer(Tag("x"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(covered("x")));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(
        &tb,
        &[
            "layers.requests",
            "layers.forward",
            "layers.again",
            "layers.spent",
        ],
    )
    .await;
    tb.advance(DELAY).await.expect("the copy");

    assert_receipt(&tb, "layers.receipts", "xx");
    assert_order_seen(&tb, "layers.sent", "x");
    assert_copy_seen(&tb, "layers.again", "xx");
    assert_order_seen(&tb, "layers.dead", "xx");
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

#[subscriber("layers.ready", reply)]
async fn answer_ready(order: &Order) -> Ready {
    Ready(order.id.to_be_bytes().to_vec())
}

fn ready_bytes() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Tag("r"))
        .include(answer_ready)
        .build()
}

// A reply that holds its bytes goes to the broker as it is. The change that gives such replies
// their layers turns this test round.
#[tokio::test]
async fn a_serialized_reply_runs_no_publish_layer() {
    let app = RustStream::new(AppInfo::new("layers-ready", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(ready_bytes()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.ready"]).await;

    let published = tb
        .broker::<MemoryBroker>()
        .published::<Order>("layers.ready.receipts")
        .assert_called_once();
    assert_eq!(published.messages()[0].headers().get_str("x-seen"), None);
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
                .include(spent)
                .dead_letter("layers.dead")
                .build(),
        )
}

/// Replies, retry copies and dead letters nest. A slot of the inner router sees that router's
/// layers alone.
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
            "layers.spent",
        ],
    )
    .await;
    tb.advance(DELAY).await.expect("the copy");

    assert_receipt(&tb, "layers.receipts", "oa");
    assert_receipt(&tb, "layers.inner.receipts", "ioa");
    assert_order_seen(&tb, "layers.sent", "i");
    assert_copy_seen(&tb, "layers.again", "ioa");
    assert_order_seen(&tb, "layers.dead", "ioa");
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
    let lines = captured.lines_with("publishing the message failed and is not repeated; the message is lost unless the broker took it");
    assert_eq!(lines.len(), 1, "{lines:?}");
    for needle in [
        "subscription=layers.requests",
        "destination=layers.receipts",
        "error=refused",
    ] {
        assert!(lines[0].contains(needle), "{needle}: {}", lines[0]);
    }
}

fn refusing_copies() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Refuses)
        .include(again)
        .out_retry(Publish)
        .build()
}

fn unrefusing_copies() -> impl RouterDef<MemoryBroker> {
    Router::new().include(again).out_retry(Publish).build()
}

/// The original of a refused copy is settled before the copy goes out, so it is not delivered
/// again and the log names the lost copy, whether the router's layer or the app's refused it.
#[tokio::test(start_paused = true)]
async fn a_layer_that_refuses_a_retry_copy_loses_it_whichever_side_it_is_on() {
    for on_app in [false, true] {
        let captured = Captured::default();
        let _installed = captured.install();
        let info = AppInfo::new("layers-refused-copy", "0.1.0");
        let tb = if on_app {
            let app = RustStream::new(info)
                .publish_layer(Refuses)
                .with_broker(MemoryBroker::new(), |b| {
                    b.include_router(unrefusing_copies())
                });
            TestApp::start(app).await
        } else {
            let app = RustStream::new(info)
                .with_broker(MemoryBroker::new(), |b| b.include_router(refusing_copies()));
            TestApp::start(app).await
        }
        .expect("harness start");

        drive(&tb, &["layers.again"]).await;
        tb.advance(DELAY).await.expect("the copy");

        let broker = tb.broker::<MemoryBroker>();
        broker
            .subscriber("layers.again")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(DELAY));
        broker
            .published::<Order>("layers.again")
            .assert_called_once();
        let lines = captured.lines_with("publishing the message failed");
        assert_eq!(lines.len(), 1, "on_app={on_app}: {lines:?}");
        for needle in [
            "subscription=layers.again",
            "error=failed to publish through the publish pipeline",
        ] {
            assert!(lines[0].contains(needle), "{needle}: {}", lines[0]);
        }
    }
}

type Losses = Arc<Mutex<Vec<String>>>;

/// Whose error a lost copy carries: the publisher's own, or the pipeline's around it.
fn kind_of(error: &(dyn Error + Send + Sync + 'static)) -> String {
    error.downcast_ref::<io::Error>().map_or_else(
        || {
            if error.is::<PipelinePublishError>() {
                let cause = error.source().map(ToString::to_string);
                format!("pipeline: {}", cause.unwrap_or_default())
            } else {
                format!("other: {error}")
            }
        },
        |own| format!("publisher: {own}"),
    )
}

#[subscriber(Queue { name: "layers.lost" })]
async fn lose(_order: &Order, ctx: &mut Context<'_, (), Losses>) -> HandlerOutcome {
    let losses = Arc::clone(ctx.state());
    HandlerOutcome::retry_after(DELAY).error(async move |failures: Failures| {
        for failed in failures {
            let (error, message) = failed.into_parts();
            let seen = message.headers().get_str("x-seen").unwrap_or_default();
            losses.lock().expect("losses").push(format!(
                "{}, seen `{seen}`, {}",
                kind_of(&*error),
                message.payload().map_or_else(
                    || "no payload".to_owned(),
                    |payload| format!("{} bytes", Bytes::len(payload)),
                ),
            ));
        }
    })
}

fn losing_bare() -> impl RouterDef<MemoryBroker, Losses> {
    Router::new().include(lose).out_retry(DownPublish).build()
}

fn losing_tagged() -> impl RouterDef<MemoryBroker, Losses> {
    Router::new()
        .publish_layer(Tag("r"))
        .include(lose)
        .out_retry(DownPublish)
        .build()
}

async fn lose_one(app: impl App) {
    let tb = TestApp::start(app).await.expect("harness start");
    tb.message(&Order { id: 1 })
        .to("layers.lost")
        .publish()
        .await
        .expect("publish");
    tb.advance(DELAY).await.expect("the copy");
}

/// The app with `routes` mounted on a memory broker.
macro_rules! mounted {
    ($app:expr, $routes:expr) => {
        $app.with_broker(MemoryBroker::new(), |b| b.include_router($routes))
    };
}

/// Where no layer runs, the publisher's own error; where one does, a `PipelinePublishError` over
/// it, with the message as the layers left it.
#[tokio::test(start_paused = true)]
async fn a_lost_copy_of_a_router_reports_its_error_and_the_message_as_it_was_sent() {
    for (app_layer, router_layer, expected) in [
        (false, false, "publisher: broker down, seen ``, 8 bytes"),
        (false, true, "pipeline: broker down, seen `r`, 8 bytes"),
        (true, false, "pipeline: broker down, seen `a`, 8 bytes"),
        (true, true, "pipeline: broker down, seen `ra`, 8 bytes"),
    ] {
        let losses = Losses::default();
        let state = Arc::clone(&losses);
        let app = RustStream::new(AppInfo::new("layers-lost", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(state));
        match (app_layer, router_layer) {
            (false, false) => lose_one(mounted!(app, losing_bare())).await,
            (false, true) => lose_one(mounted!(app, losing_tagged())).await,
            (true, false) => {
                lose_one(mounted!(app.publish_layer(Tag("a")), losing_bare())).await;
            }
            (true, true) => {
                lose_one(mounted!(app.publish_layer(Tag("a")), losing_tagged())).await;
            }
        }

        assert_eq!(*losses.lock().expect("losses"), [expected]);
    }
}

fn losing_consumed() -> impl RouterDef<MemoryBroker, Losses> {
    Router::new()
        .publish_layer(Tag("r"))
        .include(lose)
        .out_retry(ConsumingDownPublish)
        .build()
}

/// A publisher that keeps the message it refuses leaves `.error` the pipeline's error alone: no
/// bytes, and none of the headers the layers wrote.
#[tokio::test(start_paused = true)]
async fn a_layered_copy_refused_by_a_publisher_that_takes_the_buffer_leaves_nothing_to_read() {
    let losses = Losses::default();
    let state = Arc::clone(&losses);
    let app = RustStream::new(AppInfo::new("layers-consumed", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .publish_layer(Tag("a"));

    lose_one(mounted!(app, losing_consumed())).await;

    assert_eq!(
        *losses.lock().expect("losses"),
        ["pipeline: broker down, seen ``, no payload"]
    );
}

fn moved_copies() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Tag("r"))
        .include(again)
        .out_retry(Publish)
        .to("layers.moved")
        .build()
}

/// A copy sent to a destination of its own passes the layers like one sent back.
#[tokio::test(start_paused = true)]
async fn a_copy_with_a_destination_of_its_own_passes_both_layers() {
    let app = RustStream::new(AppInfo::new("layers-moved", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(moved_copies()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.again"]).await;
    tb.advance(DELAY).await.expect("the copy");

    assert_order_seen(&tb, "layers.moved", "ra");
    tb.broker::<MemoryBroker>()
        .published::<Order>("layers.again")
        .assert_called_once();
}

/// Never gives up by itself, so only the cap ends it.
#[subscriber(Queue { name: "layers.capped" })]
async fn capped(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

fn capped_copies() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Tag("r"))
        .include(capped)
        .max_attempts(nonzero!(2u32))
        .dead_letter("layers.capped.dead")
        .out_retry(Publish)
        .build()
}

/// The dead letter is a copy of the copy, so the header shows one pass of the layers for each, and
/// the layers' rewriting does not lose the count the cap reads.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_after_a_delayed_retry_passed_the_layers_once_per_copy() {
    let app = RustStream::new(AppInfo::new("layers-capped", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(capped_copies()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.capped"]).await;
    tb.advance(DELAY).await.expect("the copy");
    tb.advance(DELAY).await.expect("nothing after the cap");

    assert_copy_seen(&tb, "layers.capped", "ra");
    assert_order_seen(&tb, "layers.capped.dead", "rara");
    tb.broker::<MemoryBroker>()
        .subscriber("layers.capped")
        .assert_called(2);
}

/// Asks for a later copy every time, with no cap.
#[subscriber(Queue { name: "layers.bare" })]
async fn bare(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

/// The copies go through a publisher whose envelope has no headers.
fn bare_copies() -> impl RouterDef<MemoryBroker> {
    Router::new().include(bare).out_retry(BarePublish).build()
}

/// The copy goes on without the header the layer wrote: refusing it would lose the message.
#[tokio::test(start_paused = true)]
async fn a_retry_copy_to_a_publisher_without_headers_leaves_without_the_header_of_a_layer() {
    let captured = Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("layers-bare-layered", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(bare_copies()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.bare"]).await;
    tb.advance(DELAY).await.expect("the copy");

    let broker = tb.broker::<MemoryBroker>();
    broker.subscriber("layers.bare").assert_called(2);
    let published = broker.published::<Order>("layers.bare").assert_called(2);
    assert_eq!(published.messages()[1].headers().get_str("x-seen"), None);
    let lost = captured.lines_with("publishing the message failed and is not repeated");
    assert_eq!(lost, Vec::<String>::new());
    let lines = captured.lines_with("without the headers a publish layer left on it");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("destination=layers.bare"), "{}", lines[0]);
}

#[tokio::test(start_paused = true)]
async fn the_copy_over_a_publisher_without_headers_arrives_when_no_layer_writes_one() {
    let app = RustStream::new(AppInfo::new("layers-bare-kept", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(bare_copies()));
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.bare"]).await;
    tb.advance(DELAY).await.expect("the copy");

    let broker = tb.broker::<MemoryBroker>();
    broker.subscriber("layers.bare").assert_called(2);
    broker.published::<Order>("layers.bare").assert_called(2);
}
