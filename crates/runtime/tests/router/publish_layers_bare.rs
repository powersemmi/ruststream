//! A header layer over publishers without headers: the service builds and starts, a retry copy and
//! a dead letter leave without what the layer wrote, and ready bytes pass no layer.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher, MemorySubscriber};
use ruststream::runtime::{
    Identity, OutPipeline, Outgoing, PublishIdentity, PublishLayer, PublishNext, PublishPipeline,
    Setup,
};
use ruststream::testing::{Coordinator, InProcess, TestApp, TestableBroker};
use ruststream::{
    AddressedCopies, Connected, ConnectedBroker, DefaultPublish, OutgoingMessage, PairError,
    RawMessage, SendBroker, Subscribe, register_testable_broker,
};

use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;
use crate::log_capture::Captured;
use crate::retry::envelope::{BarePublish, BareQueue, ByNamePublish};
use crate::router::publish_layers::{Tag, drive};

const DELAY: Duration = Duration::from_secs(5);

/// What the runtime warns when a copy is sent without what a publish layer wrote.
const LAYER_LEFT_BEHIND: &str = "without the headers a publish layer left on it";

/// Writes a header, and counts the publishes it saw.
#[derive(Clone, Default)]
struct Counting(Arc<AtomicU32>);

impl PublishLayer for Counting {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        out.headers_mut().insert("x-seen", "c");
        next.run(out).await
    }
}

/// Asks for every delivery again, so the cap sends it on.
#[subscriber("layers.bare.capped")]
async fn capped(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

/// Asks for a later copy every time, with no cap.
#[subscriber(Queue { name: "layers.bare.routed" })]
async fn routed_copy(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

async fn assert_dead_letter_leaves_bare(app: impl App) {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.bare.capped"]).await;

    let broker = tb.broker::<MemoryBroker>();
    broker.subscriber("layers.bare.capped").assert_called(2);
    let dead = broker
        .published::<Order>("bare.layers.dead")
        .assert_called_once()
        .with(&Order { id: 1 });
    assert!(dead.messages()[0].headers().is_empty(), "no header");
    let lines = captured.lines_with(LAYER_LEFT_BEHIND);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains("destination=bare.layers.dead"),
        "{}",
        lines[0]
    );
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_leaves_without_the_header_of_an_app_layer() {
    let app = RustStream::new(AppInfo::new("layers-bare-dead", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::new()
                    .include(capped)
                    .max_attempts(nonzero!(2u32))
                    .dead_letter("bare.layers.dead")
                    .out_retry(ByNamePublish)
                    .build(),
            )
        });
    assert_dead_letter_leaves_bare(app).await;
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_leaves_without_the_header_of_a_router_layer() {
    let app = RustStream::new(AppInfo::new("layers-bare-dead-routed", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include_router(
                Router::new()
                    .publish_layer(Tag("r"))
                    .include(capped)
                    .max_attempts(nonzero!(2u32))
                    .dead_letter("bare.layers.dead")
                    .out_retry(ByNamePublish)
                    .build(),
            )
        },
    );
    assert_dead_letter_leaves_bare(app).await;
}

#[tokio::test(start_paused = true)]
async fn a_retry_copy_leaves_without_the_header_of_a_router_layer() {
    let captured = Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("layers-bare-routed", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include_router(
                Router::new()
                    .publish_layer(Tag("r"))
                    .include(routed_copy)
                    .out_retry(BarePublish)
                    .build(),
            )
        },
    );
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.bare.routed"]).await;
    tb.advance(DELAY).await.expect("the copy");

    let broker = tb.broker::<MemoryBroker>();
    broker.subscriber("layers.bare.routed").assert_called(2);
    let published = broker
        .published::<Order>("layers.bare.routed")
        .assert_called(2);
    assert!(published.messages()[1].headers().is_empty(), "no header");
    let lines = captured.lines_with(LAYER_LEFT_BEHIND);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains("destination=layers.bare.routed"),
        "{}",
        lines[0]
    );
}

/// A reply that already holds its bytes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "layers.bare.ready.receipts")]
struct Ready(Vec<u8>);

#[subscriber("layers.bare.ready", reply)]
async fn answer_ready(order: &Order) -> Ready {
    Ready(order.id.to_be_bytes().to_vec())
}

#[tokio::test]
async fn a_serialized_reply_leaves_a_publisher_without_headers_past_a_header_layer() {
    let layer = Counting::default();
    let app = RustStream::new(AppInfo::new("layers-bare-ready", "0.1.0"))
        .publish_layer(layer.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer_ready).out_reply(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    drive(&tb, &["layers.bare.ready"]).await;

    let published = tb
        .broker::<MemoryBroker>()
        .published::<Order>("layers.bare.ready.receipts")
        .assert_called_once()
        .with_raw(&1_u32.to_be_bytes());
    assert!(published.messages()[0].headers().is_empty(), "no header");
    assert_eq!(layer.0.load(Ordering::Relaxed), 0);
}

/// A broker whose default publisher writes no headers.
#[derive(Clone, Default)]
struct BareBroker(MemoryBroker);

struct ConnectedBare(ConnectedMemoryBroker);

impl Broker for BareBroker {
    type Error = <MemoryBroker as Broker>::Error;
    type Connected = ConnectedBare;

    async fn connect(self) -> Result<ConnectedBare, Self::Error> {
        self.0.connect().await.map(ConnectedBare)
    }
}

impl ConnectedBroker for ConnectedBare {
    type Error = <ConnectedMemoryBroker as ConnectedBroker>::Error;
    type Closed = ();

    async fn shutdown(self) -> Result<(), Self::Error> {
        self.0.shutdown().await?;
        Ok(())
    }
}

/// The bus has no server, so the harness connects through the ordinary `connect`.
impl InProcess for BareBroker {
    fn connect_in_process(self) -> impl Future<Output = Result<ConnectedBare, Self::Error>> {
        self.connect()
    }
}

impl TestableBroker for ConnectedBare {
    fn install_coordinator(&self, coordinator: Coordinator) {
        self.0.install_coordinator(coordinator);
    }

    fn inject(&self, message: OutgoingMessage<'_>) {
        self.0.inject(message);
    }

    fn published(&self, name: &str) -> Vec<RawMessage> {
        self.0.published(name)
    }
}

register_testable_broker!(BareBroker);

impl PublishPolicy<ConnectedBare> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedBare) -> Result<BareQueue, PairError> {
        PublishPolicy::<ConnectedMemoryBroker>::pair(self, &connected.0).await
    }
}

impl DefaultPublish for ConnectedBare {
    type Policy = BarePublish;
}

impl Subscribe for ConnectedBare {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<MemorySubscriber, Self::Error> {
        self.0.subscribe(name).await
    }
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Mirror;

#[subscriber("generic.confirm", reply("generic.receipts"))]
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("generic.mirror")]
async fn mirror(order: &Order, Out(out): Out<impl Publisher, Mirror>) -> HandlerOutcome {
    match out.message(order).to("generic.mirrored").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// Asks for a later copy every time; the test moves the clock once.
#[subscriber("generic.retried")]
async fn retried(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

/// Publishes nothing of its own.
#[subscriber("generic.audit")]
async fn audit(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

// The bounds are the ones a generic service wrote before a publish layer had anything to say about
// headers: a new one here breaks every such service.
fn under_a_header_layer<B>(broker: B) -> impl App
where
    B: SendBroker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync + 'static,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + Sync + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher + Send + Sync + 'static,
{
    RustStream::new(AppInfo::new("generic", "0.1.0"))
        .publish_layer(Tag("a"))
        .with_broker(broker, |b| {
            b.include(confirm)
                .include(mirror)
                .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
                .include(retried)
                .out_retry(<Connected<B> as DefaultPublish>::Policy::default())
                .include(audit)
        })
}

/// Code generic over the publish pipeline.
fn over_any_pipeline<P>(app: RustStream<Identity, (), P, Setup>) -> impl App
where
    P: PublishPipeline + OutPipeline<MemoryPublisher> + Clone + Send + 'static,
{
    app.with_broker(MemoryBroker::new(), |b| b.include(audit).include(confirm))
}

/// Code generic over a publish layer.
fn over_any_layer<L>(layer: L) -> impl App
where
    L: PublishLayer + Clone + Send + 'static,
{
    RustStream::new(AppInfo::new("generic-layer", "0.1.0"))
        .publish_layer(layer)
        .with_broker(MemoryBroker::new(), |b| b.include(audit).include(confirm))
}

const POSITIONS: [&str; 4] = [
    "generic.confirm",
    "generic.mirror",
    "generic.retried",
    "generic.audit",
];

#[tokio::test(start_paused = true)]
async fn a_header_layer_starts_over_a_publisher_without_headers_in_every_position() {
    let tb = TestApp::start(under_a_header_layer(BareBroker::default()))
        .await
        .expect("harness start");

    for to in POSITIONS {
        tb.message(&Order { id: 1 })
            .to(to)
            .publish()
            .await
            .expect("publish");
    }
    tb.advance(DELAY).await.expect("the copy");

    let broker = tb.broker::<BareBroker>();
    broker.subscriber("generic.confirm").assert_called_once();
    broker.subscriber("generic.mirror").assert_called_once();
    broker.subscriber("generic.retried").assert_called(2);
    broker.subscriber("generic.audit").assert_called_once();
}

/// Starts `app` and sees one request answered.
async fn assert_confirms(app: impl App) {
    let tb = TestApp::start(app).await.expect("harness start");
    drive(&tb, &["generic.confirm"]).await;
    tb.broker::<MemoryBroker>()
        .published::<Receipt>("generic.receipts")
        .assert_called_once();
}

#[tokio::test]
async fn code_generic_over_a_broker_a_layer_or_a_pipeline_mounts() {
    assert_confirms(under_a_header_layer(MemoryBroker::new())).await;
    assert_confirms(over_any_layer(Tag("l"))).await;
    assert_confirms(over_any_pipeline::<PublishIdentity>(RustStream::new(
        AppInfo::new("generic-pipeline", "0.1.0"),
    )))
    .await;
}
