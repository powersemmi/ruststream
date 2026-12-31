//! What the publish layers of the app and of a router cover on the compio runner.

use std::error::Error;
use std::time::Duration;

use compio::runtime::Runtime;
use ruststream::memory::local::{
    LocalMemoryBroker, LocalMemoryPublish, LocalMemoryPublisher, LocalMemorySource,
};
use ruststream::runtime::compio::{App, AppInfo, RustStream, Setup};
use ruststream::runtime::{
    HandlerOutcome, Identity, Out, OutPipeline, Outgoing as WireOut, PublishLayer, PublishNext,
    PublishPipeline, Router, RouterDef,
};
use ruststream::testing::compio::TestApp;
use ruststream::{OutSlot, Outgoing, Publisher, nonzero, subscriber};
use serde::{Deserialize, Serialize};

use super::bare::ByNamePublish;

type Bus = LocalMemoryBroker<8>;

const LATER: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u32,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "layers.receipts")]
struct Receipt {
    id: u32,
}

/// Appends its letter to `x-seen`, so a message shows every layer it passed, in order.
#[derive(Clone)]
struct Tag(&'static str);

impl PublishLayer for Tag {
    async fn on_publish<'a, Next: PublishPipeline, Sender: Publisher>(
        &'a self,
        out: &'a mut WireOut<'_>,
        next: PublishNext<'a, Next, Sender>,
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

#[derive(OutSlot)]
#[publishes(Order)]
struct Sent;

#[subscriber(LocalMemorySource::new("layers.requests"), reply)]
async fn answer(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber(LocalMemorySource::new("layers.forward"))]
async fn forward(order: &Order, Out(out): Out<impl Publisher, Sent>) -> HandlerOutcome {
    match out.message(order).to("layers.sent").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber(LocalMemorySource::new("layers.audit"))]
async fn audit_local(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Retries the first delivery; the copy is the one a layer has tagged.
#[subscriber(LocalMemorySource::new("layers.again"))]
async fn again(_order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    if ctx.headers().get_str("x-seen").is_some() {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::retry_after(LATER)
    }
}

#[subscriber(LocalMemorySource::new("layers.spent"))]
async fn spent(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

/// Asks for a later copy every time; its copies go to its own name, which keeps no headers.
#[subscriber(LocalMemorySource::new("bare.layers.again"))]
async fn bare_again(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(LATER)
}

#[subscriber(LocalMemorySource::new("layers.capped"))]
async fn capped(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

fn requests<P>(app: RustStream<Identity, (), P, Setup>) -> impl App
where
    P: PublishPipeline + OutPipeline<LocalMemoryPublisher<8>> + Clone + Send + 'static,
{
    app.with_broker(Bus::new(), |b| b.include(audit_local).include(answer))
}

fn covered() -> impl RouterDef<Bus> {
    Router::new()
        .publish_layer(Tag("r"))
        .include(answer)
        .include(forward)
        .out(Sent, LocalMemoryPublish)
        .include(again)
        .out_retry(LocalMemoryPublish)
        .include(spent)
        .dead_letter("layers.dead")
        .build()
}

/// The `x-seen` of every message published to `name`, empty where no layer wrote it.
fn seen(tb: &TestApp, name: &str) -> Vec<String> {
    tb.broker::<Bus>()
        .published::<Order>(name)
        .messages()
        .iter()
        .map(|message| {
            message
                .headers()
                .get_str("x-seen")
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

#[test]
fn a_router_and_the_app_both_cover_what_the_router_publishes_except_its_slot()
-> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("layers", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| b.include_router(covered()));

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        for to in [
            "layers.requests",
            "layers.forward",
            "layers.again",
            "layers.spent",
        ] {
            tb.broker::<Bus>()
                .message(&Order { id: 1 })
                .to(to)
                .publish()
                .await?;
        }
        tb.advance(LATER).await?;

        tb.broker::<Bus>()
            .published::<Receipt>("layers.receipts")
            .assert_called_once()
            .with_header("x-seen", b"ra");
        assert_eq!(seen(&tb, "layers.sent"), ["r"]);
        assert_eq!(seen(&tb, "layers.dead"), ["ra"]);
        // The test's own publish is the first message on the queue, the copy the second.
        assert_eq!(seen(&tb, "layers.again"), ["", "ra"]);
        tb.shutdown().await?;
        Ok(())
    })
}

/// The replies of a scope chain are covered beside the other reply tests.
#[test]
fn the_scope_chain_runs_the_app_layer_once_on_a_slot_and_a_retry_copy() -> Result<(), Box<dyn Error>>
{
    let app = RustStream::new(AppInfo::new("layers-chain", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| {
            b.include(forward)
                .out(Sent, LocalMemoryPublish)
                .include(again)
                .out_retry(LocalMemoryPublish)
        });

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        for to in ["layers.forward", "layers.again"] {
            tb.broker::<Bus>()
                .message(&Order { id: 1 })
                .to(to)
                .publish()
                .await?;
        }
        tb.advance(LATER).await?;

        assert_eq!(seen(&tb, "layers.sent"), ["a"]);
        assert_eq!(seen(&tb, "layers.again"), ["", "a"]);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_retry_copy_and_a_dead_letter_leave_without_the_header_of_the_app_layer()
-> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("layers-headerless", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| {
            b.include(bare_again)
                .out_retry(ByNamePublish)
                .include(capped)
                .max_attempts(nonzero!(2u32))
                .dead_letter("bare.layers.dead")
                .out_retry(ByNamePublish)
        });

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        for to in ["bare.layers.again", "layers.capped"] {
            tb.broker::<Bus>()
                .message(&Order { id: 1 })
                .to(to)
                .publish()
                .await?;
        }
        tb.advance(LATER).await?;

        // The test's own publish is the first message on the queue, the copy the second.
        assert_eq!(seen(&tb, "bare.layers.again"), ["", ""]);
        assert_eq!(seen(&tb, "bare.layers.dead"), [""]);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_generic_function_mounts_on_an_app_with_and_without_a_publish_layer()
-> Result<(), Box<dyn Error>> {
    let info = || AppInfo::new("generic", "0.1.0");

    Runtime::new()?.block_on(async {
        let layered =
            TestApp::start(requests(RustStream::new(info()).publish_layer(Tag("a")))).await?;
        layered
            .broker::<Bus>()
            .message(&Order { id: 1 })
            .to("layers.requests")
            .publish()
            .await?;
        assert_eq!(seen(&layered, "layers.receipts"), ["a"]);
        layered.shutdown().await?;

        let bare = TestApp::start(requests(RustStream::new(info()))).await?;
        bare.broker::<Bus>()
            .message(&Order { id: 1 })
            .to("layers.requests")
            .publish()
            .await?;
        assert_eq!(seen(&bare, "layers.receipts"), [""]);
        bare.shutdown().await?;
        Ok(())
    })
}
