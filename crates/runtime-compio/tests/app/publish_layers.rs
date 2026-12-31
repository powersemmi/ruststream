//! What the publish layers of the app and of a router cover on the compio runner.

use std::error::Error;
use std::future::ready;
use std::time::Duration;

use compio::runtime::Runtime;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryPublish, LocalMemoryPublisher,
    LocalMemorySource,
};
use ruststream::runtime::compio::{App, AppInfo, RustStream, Setup};
use ruststream::runtime::{
    ContextKind, HandlerOutcome, Identity, Out, OutPipeline, Outgoing as WireOut, PublishLayer,
    PublishNext, PublishPipeline, PublishTransform, Reads, Reply, Router, RouterDef,
};
use ruststream::testing::compio::TestApp;
use ruststream::{
    AddressedCopies, Broker, Connected, DefaultPublish, FromFramework, HeaderMap, OutSlot,
    Outgoing, OutgoingFor, PairError, PublishOutcome, PublishPolicy, Publisher, Serialized,
    Subscribe, subscriber,
};
use serde::{Deserialize, Serialize};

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

/// Refuses every publish to a destination ending in `.refused`.
#[derive(Clone)]
struct Refuse;

impl PublishLayer for Refuse {
    async fn on_publish<'a, Next: PublishPipeline, Sender: Publisher>(
        &'a self,
        out: &'a mut WireOut<'_>,
        next: PublishNext<'a, Next, Sender>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name().ends_with(".refused") {
            return Err("refused".into());
        }
        next.run(out).await
    }
}

/// The bus publisher with a header of its own on every message.
#[derive(Clone)]
struct Based(LocalMemoryPublisher<8>, HeaderMap);

impl Publisher for Based {
    type Payload = <LocalMemoryPublisher<8> as Publisher>::Payload;
    type Error = <LocalMemoryPublisher<8> as Publisher>::Error;
    type Options = <LocalMemoryPublisher<8> as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.0.send(msg, options, by).await
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        Some(&self.1)
    }
}

struct BasedPublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<8>> for BasedPublish {
    type Live = Based;

    fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<8>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        let mut base = HeaderMap::new();
        base.insert("x-tenant", "acme");
        ready(Ok(Based(connected.publisher(), base)))
    }
}

/// A reply that carries its own bytes.
#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

#[subscriber(LocalMemorySource::new("layers.raw"), reply("layers.raw-receipts"))]
async fn answer_raw(order: &Order) -> Raw {
    Raw(order.id.to_string().into_bytes())
}

#[subscriber(
    LocalMemorySource::new("layers.raw-refused"),
    reply("layers.raw-receipts.refused")
)]
async fn answer_raw_refused(order: &Order) -> Raw {
    Raw(order.id.to_string().into_bytes())
}

/// A bus publisher whose destinations have no headers, which only its answer by name says.
#[derive(Clone)]
struct Unheaded(LocalMemoryPublisher<8>);

impl Publisher for Unheaded {
    type Payload = <LocalMemoryPublisher<8> as Publisher>::Payload;
    type Error = <LocalMemoryPublisher<8> as Publisher>::Error;
    type Options = <LocalMemoryPublisher<8> as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.0.send(msg, options, by).await
    }

    fn carries_headers(&self, _destination: &str) -> bool {
        false
    }
}

struct UnheadedPublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<8>> for UnheadedPublish {
    type Live = Unheaded;

    fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<8>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(Unheaded(connected.publisher())))
    }
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Sent;

#[derive(OutSlot)]
#[publishes(Receipt)]
struct Kept;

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

#[subscriber(LocalMemorySource::new("layers.keep"))]
async fn keep(order: &Order, Out(out): Out<impl Publisher, Kept>) -> HandlerOutcome {
    match out.message(&Receipt { id: order.id }).publish().await {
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

fn requests<P>(app: RustStream<Identity, (), P, Setup>) -> impl App
where
    P: PublishPipeline + OutPipeline<LocalMemoryPublisher<8>> + Clone + Send + 'static,
{
    app.with_broker(Bus::new(), |b| b.include(audit_local).include(answer))
}

/// Reads and writes nothing, so it mounts over any broker.
#[derive(Clone)]
struct Untouched;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Untouched {
    type Destination = Reads;

    fn apply(&self, _: &mut WireOut<'_>, _: &mut Option<Options>, _: &K::View<'_>) {}
}

#[subscriber("layers.generic")]
async fn mirror(order: &Order, Out(out): Out<impl Publisher, Sent>) -> HandlerOutcome {
    match out.message(order).to("layers.mirrored").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber("layers.generic-transformed")]
async fn transformed(order: &Order, Out(out): Out<impl Publisher, Sent>) -> HandlerOutcome {
    match out.message(order).to("layers.transformed").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// Slots over a broker the function does not know.
fn mirrors<B>(broker: B) -> impl App
where
    B: Broker + Send + Sync + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + Sync + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher + 'static,
{
    RustStream::new(AppInfo::new("mirrors", "0.1.0")).with_broker(broker, |b| {
        b.include(mirror)
            .out(Sent, <Connected<B> as DefaultPublish>::Policy::default())
            .include(transformed)
            .out(Sent, <Connected<B> as DefaultPublish>::Policy::default())
            .transform(Untouched)
    })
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

/// The error and every cause under it, as one line.
fn chain(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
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

/// Publishes one order on `to`.
// The harness is driven on its own thread; its future carries no `Send`.
#[allow(clippy::future_not_send)]
async fn order_to(tb: &TestApp, to: &str) -> Result<(), Box<dyn Error>> {
    tb.broker::<Bus>()
        .message(&Order { id: 1 })
        .to(to)
        .publish()
        .await?;
    Ok(())
}

/// The bytes and `header` of the one message published to `name`.
fn reply_on(tb: &TestApp, name: &str, header: &str) -> (Vec<u8>, Option<String>) {
    let published = tb
        .broker::<Bus>()
        .published::<Order>(name)
        .assert_called_once();
    let message = &published.messages()[0];
    (
        message.payload().to_vec(),
        message.headers().get_str(header).map(str::to_owned),
    )
}

#[test]
fn a_raw_reply_passes_the_router_layer_and_the_app_layer() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("raw-layers", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| {
            b.include_router(
                Router::new()
                    .publish_layer(Tag("r"))
                    .include(answer_raw_refused)
                    .build(),
            )
            .include(answer_raw)
        });

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        order_to(&tb, "layers.raw").await?;
        order_to(&tb, "layers.raw-refused").await?;

        assert_eq!(
            reply_on(&tb, "layers.raw-receipts", "x-seen"),
            (b"1".to_vec(), Some("a".to_owned()))
        );
        assert_eq!(
            reply_on(&tb, "layers.raw-receipts.refused", "x-seen"),
            (b"1".to_vec(), Some("ra".to_owned()))
        );
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_raw_reply_a_layer_refuses_is_not_published() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("raw-refused", "0.1.0"))
        .publish_layer(Refuse)
        .with_broker(Bus::new(), |b| b.include(answer_raw_refused));

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        order_to(&tb, "layers.raw-refused").await?;

        tb.broker::<Bus>()
            .subscriber("layers.raw-refused")
            .assert_called_once();
        tb.broker::<Bus>()
            .published::<Order>("layers.raw-receipts.refused")
            .assert_called(0);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn base_headers_reach_a_raw_reply_under_a_layer() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("raw-based", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| {
            b.include(answer_raw).out(Reply, BasedPublish)
        });

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        order_to(&tb, "layers.raw").await?;

        assert_eq!(
            reply_on(&tb, "layers.raw-receipts", "x-tenant").1,
            Some("acme".to_owned())
        );
        assert_eq!(
            reply_on(&tb, "layers.raw-receipts", "x-seen").1,
            Some("a".to_owned())
        );
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_header_layer_is_left_out_of_a_raw_reply_to_a_destination_without_headers()
-> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("raw-unheaded", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| {
            b.include(answer_raw).out(Reply, UnheadedPublish)
        });

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app).await?;
        order_to(&tb, "layers.raw").await?;

        assert_eq!(
            reply_on(&tb, "layers.raw-receipts", "x-seen"),
            (b"1".to_vec(), None)
        );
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

#[test]
fn a_generic_function_mounts_slots_over_its_broker() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::start(mirrors(Bus::new())).await?;
        tb.broker::<Bus>()
            .message(&Order { id: 1 })
            .to("layers.generic")
            .publish()
            .await?;
        tb.broker::<Bus>()
            .message(&Order { id: 2 })
            .to("layers.generic-transformed")
            .publish()
            .await?;
        assert_eq!(seen(&tb, "layers.mirrored"), [""]);
        assert_eq!(seen(&tb, "layers.transformed"), [""]);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_header_layer_over_a_reply_without_headers_is_refused_at_startup() -> Result<(), Box<dyn Error>>
{
    let app = RustStream::new(AppInfo::new("refused", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| {
            b.include(answer).out(Reply, UnheadedPublish)
        });

    Runtime::new()?.block_on(async {
        let error = TestApp::start(app)
            .await
            .expect_err("the app is refused at startup");
        let text = chain(&error);
        assert!(
            text.contains(
                "subscription `layers.requests`: publish layer `Tag` needs headers, and the \
                 publisher of its replies writes no headers to `layers.receipts`."
            ),
            "{text}"
        );
        assert!(text.contains("`BarePublishLayer`"), "{text}");
        assert!(!text.contains("never retries"), "{text}");
        Ok(())
    })
}

#[test]
fn a_header_layer_over_a_slot_without_headers_is_refused_at_startup() -> Result<(), Box<dyn Error>>
{
    let app = RustStream::new(AppInfo::new("refused-slot", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(Bus::new(), |b| b.include(keep).out(Kept, UnheadedPublish));

    Runtime::new()?.block_on(async {
        let error = TestApp::start(app)
            .await
            .expect_err("the app is refused at startup");
        let text = chain(&error);
        assert!(
            text.contains(
                "subscription `layers.keep`: publish layer `Tag` needs headers, and the \
                 publisher of its slot `Kept` writes no headers to `layers.receipts`."
            ),
            "{text}"
        );
        Ok(())
    })
}
