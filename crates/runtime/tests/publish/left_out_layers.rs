//! A publish layer that writes headers is left out for a publisher whose messages have none, and
//! every other layer of the chain runs.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
// The test's brokers and handlers answer at once, and `async fn` keeps them as a service writes them.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::HashSet;
use std::error::Error;
use std::future::ready;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher, MemorySubscriber};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, IntoSource, Outgoing, PublishDynLayer,
    PublishDynNext, PublishDynStack, PublishLayer, PublishNext, PublishPipeline,
};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, FromFramework, OutgoingFor, PairError, PublishOutcome, RedeliveryAddress,
    RedeliveryAddressed, Subscribe, SubscriptionSource, nonzero,
};

use crate::bare_queue::BarePublish;
use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;
use crate::log_capture::Captured;
use crate::retry::envelope::{CountedQueue, UnbasedByNamePublish};

const DELAY: Duration = Duration::from_secs(5);

/// What the startup says of a layer it leaves out.
const LEFT_OUT_AT_STARTUP: &str = "should be a `BarePublishLayer`";

/// What a publish says of a layer left out for a destination nobody was told about.
const LEFT_OUT_OF_A_PUBLISH: &str = "is left out of the publish";

/// The destinations a layer saw, in order.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Seen {
    fn record(&self, name: &str) {
        self.0.lock().expect("seen").push(name.to_owned());
    }

    fn sorted(&self) -> Vec<String> {
        let mut names = self.0.lock().expect("seen").clone();
        names.sort();
        names
    }
}

/// Writes a header where the message has none, and records what it ran over.
#[derive(Clone, Default)]
struct Signing(Seen);

impl PublishLayer for Signing {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.0.record(out.name());
        if out.headers().get("x-signed").is_none() {
            out.headers_mut().insert("x-signed", "yes");
        }
        next.run(out).await
    }
}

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

/// Sends a message on from one destination to another.
#[derive(Clone)]
struct Rename(&'static str, &'static str);

impl BarePublishLayer for Rename {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name() == self.0 {
            out.set_name(self.1);
        }
        next.run(out).await
    }
}

/// [`Signing`] in a list built at run time.
struct SigningInList(Seen);

impl PublishDynLayer for SigningInList {
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishDynNext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a>> {
        self.0.record(out.name());
        out.headers_mut().insert("x-signed", "yes");
        next.run(out)
    }
}

/// A reply that already holds its bytes, to a name without headers.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "bare.ready.out")]
struct BareReady(Vec<u8>);

/// A reply that already holds its bytes, to a name with headers.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "names.ready.out")]
struct NamedReady(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Order)]
struct Sent;

#[subscriber("left.reply", reply("bare.reply.out"))]
async fn answer(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("left.batch", reply("bare.batch.out"))]
async fn answer_batch(orders: &[Order]) -> Vec<Receipt> {
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[subscriber("left.ready", reply)]
async fn answer_ready(order: &Order) -> BareReady {
    BareReady(order.id.to_be_bytes().to_vec())
}

#[subscriber("left.headered.reply", reply("names.reply.out"))]
async fn answer_headered(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("left.headered.batch", reply("names.batch.out"))]
async fn answer_batch_headered(orders: &[Order]) -> Vec<Receipt> {
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[subscriber("left.headered.ready", reply)]
async fn answer_ready_headered(order: &Order) -> NamedReady {
    NamedReady(order.id.to_be_bytes().to_vec())
}

#[subscriber("left.slot")]
async fn forward(order: &Order, Out(out): Out<impl Publisher, Sent>) -> HandlerOutcome {
    for to in ["bare.slot.out", "names.slot.out"] {
        if out.message(order).to(to).publish().await.is_err() {
            return HandlerOutcome::drop();
        }
    }
    HandlerOutcome::ack()
}

/// The same forwarding, written without the macro.
struct Forwarding;

impl<P> Handle<Order, (), Outs<(P,)>> for Forwarding
where
    P: OutEntry<Sent, Wire: Publisher>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        for to in ["bare.manual.out", "names.manual.out"] {
            let sent = outs.get(Sent).message(order).to(to).publish().await;
            sent.map_err(|_| HandlerOutcome::drop())?;
        }
        Ok(())
    }
}

#[subscriber(Queue { name: "bare.copied" })]
async fn copied(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(Queue { name: "names.copied" })]
async fn copied_headered(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(CountedQueue::new("left.spent.bare"))]
async fn spend(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("left.spent.names"))]
async fn spend_headered(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

fn info() -> AppInfo {
    AppInfo::new("left-out", "0.1.0")
}

/// Sends one order to each of `names` and settles.
async fn drive(tb: &TestApp<()>, names: &[&str]) {
    for name in names {
        tb.message(&Order { id: 7 })
            .to(*name)
            .publish()
            .await
            .expect("publish failed");
    }
    tb.settle().await.expect("settle failed");
}

fn published_to(tb: &TestApp<()>, name: &str) -> Vec<Vec<u8>> {
    tb.broker::<MemoryBroker>()
        .published::<Order>(name)
        .messages()
        .iter()
        .map(|msg| msg.payload().to_vec())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_header_layer_is_left_out_of_every_position_over_a_publisher_without_headers() {
    let layer = Signing::default();
    let app = RustStream::new(info())
        .publish_layer(layer.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out_reply(BarePublish)
                .include(answer_batch.batch(nonzero!(8)))
                .out_reply(BarePublish)
                .include(answer_ready)
                .out_reply(BarePublish)
                .include(forward)
                .out(Sent, BarePublish)
                .include(subscriber("left.manual", Forwarding).build())
                .out(Sent, BarePublish)
                .include(copied)
                .out_retry(BarePublish)
                .include(spend)
                .max_attempts(nonzero!(1u32))
                .dead_letter("bare.dead")
                .out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    drive(
        &tb,
        &[
            "left.reply",
            "left.batch",
            "left.ready",
            "left.slot",
            "left.manual",
            "bare.copied",
            "left.spent.bare",
        ],
    )
    .await;
    tb.advance(DELAY).await.expect("the copy");

    for name in [
        "bare.reply.out",
        "bare.batch.out",
        "bare.ready.out",
        "bare.slot.out",
        "names.slot.out",
        "bare.manual.out",
        "bare.dead",
    ] {
        assert_eq!(published_to(&tb, name).len(), 1, "{name}");
    }
    assert_eq!(published_to(&tb, "bare.copied").len(), 2);
    // A `Bare` publisher sends no headers to any name.
    assert_eq!(layer.0.sorted(), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_header_layer_runs_for_the_names_that_keep_headers_alone() {
    let layer = Signing::default();
    let app = RustStream::new(info())
        .publish_layer(layer.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out_reply(UnbasedByNamePublish)
                .include(answer_headered)
                .out_reply(UnbasedByNamePublish)
                .include(answer_batch.batch(nonzero!(8)))
                .out_reply(UnbasedByNamePublish)
                .include(answer_batch_headered.batch(nonzero!(8)))
                .out_reply(UnbasedByNamePublish)
                .include(answer_ready)
                .out_reply(UnbasedByNamePublish)
                .include(answer_ready_headered)
                .out_reply(UnbasedByNamePublish)
                .include(forward)
                .out(Sent, UnbasedByNamePublish)
                .include(subscriber("left.manual", Forwarding).build())
                .out(Sent, UnbasedByNamePublish)
                .include(copied)
                .out_retry(UnbasedByNamePublish)
                .include(copied_headered)
                .out_retry(UnbasedByNamePublish)
                .include(spend)
                .max_attempts(nonzero!(1u32))
                .dead_letter("bare.dead")
                .out_retry(UnbasedByNamePublish)
                .include(spend_headered)
                .max_attempts(nonzero!(1u32))
                .dead_letter("names.dead")
                .out_retry(UnbasedByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    drive(
        &tb,
        &[
            "left.reply",
            "left.headered.reply",
            "left.batch",
            "left.headered.batch",
            "left.ready",
            "left.headered.ready",
            "left.slot",
            "left.manual",
            "bare.copied",
            "names.copied",
            "left.spent.bare",
            "left.spent.names",
        ],
    )
    .await;
    tb.advance(DELAY).await.expect("the copies");

    for name in ["bare.copied", "names.copied"] {
        assert_eq!(published_to(&tb, name).len(), 2, "{name}");
    }
    for name in [
        "bare.reply.out",
        "bare.batch.out",
        "bare.ready.out",
        "bare.dead",
    ] {
        assert_eq!(published_to(&tb, name).len(), 1, "{name}");
    }
    assert_eq!(
        layer.0.sorted(),
        [
            "names.batch.out",
            "names.copied",
            "names.dead",
            "names.manual.out",
            "names.ready.out",
            "names.reply.out",
            "names.slot.out",
        ]
    );
}

impl IntoSource for Queue {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

/// Retries the first delivery, and answers the next one.
#[derive(Default)]
struct RetriedOnce(AtomicBool);

impl Handle<Order, Receipt> for RetriedOnce {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Receipt, HandlerOutcome>> {
        ready(if self.0.swap(true, Ordering::SeqCst) {
            Ok(Receipt { id: order.id })
        } else {
            Err(HandlerOutcome::retry_after(DELAY))
        })
    }
}

#[tokio::test(start_paused = true)]
async fn the_choice_is_made_for_each_publisher_of_a_subscription() {
    let layer = Signing::default();
    let app = RustStream::new(info())
        .publish_layer(layer.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(
                subscriber(
                    Queue {
                        name: "bare.orders",
                    },
                    RetriedOnce::default(),
                )
                .reply()
                .to("names.orders.out")
                .build(),
            )
            .out_reply(UnbasedByNamePublish)
            .out_retry(UnbasedByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    drive(&tb, &["bare.orders"]).await;
    tb.advance(DELAY).await.expect("the copy");

    assert_eq!(published_to(&tb, "bare.orders").len(), 2);
    assert_eq!(published_to(&tb, "names.orders.out").len(), 1);
    assert_eq!(layer.0.sorted(), ["names.orders.out"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_layers_around_a_left_out_one_run() {
    let layer = Signing::default();
    let app = RustStream::new(info())
        .publish_layer(Frame(b'a'))
        .publish_layer(layer.clone())
        .publish_layer(Frame(b'b'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).out_reply(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    drive(&tb, &["left.reply"]).await;

    assert_eq!(
        published_to(&tb, "bare.reply.out"),
        [br#"{"id":7}ba"#.to_vec()]
    );
    assert_eq!(layer.0.sorted(), Vec::<String>::new());
}

/// The names a broker has learnt to hold no headers, filled as subscriptions open.
#[derive(Clone, Default)]
struct Learnt(Arc<Mutex<HashSet<String>>>);

#[derive(Clone)]
struct Learning(MemoryPublisher, Learnt);

impl Publisher for Learning {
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
        !self.1.0.lock().expect("learnt").contains(destination)
    }
}

#[derive(Clone)]
struct LearningPublish(Learnt);

impl PublishPolicy<ConnectedMemoryBroker> for LearningPublish {
    type Live = Learning;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<Learning, PairError> {
        Ok(Learning(connected.publisher(), self.0))
    }
}

/// The subscription that reads `late.jobs` without headers, and says so once it is open.
#[derive(Clone)]
struct LateJobs(Learnt);

impl SubscriptionSource<ConnectedMemoryBroker> for LateJobs {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "late.jobs"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        self.0
            .0
            .lock()
            .expect("learnt")
            .insert("late.jobs".to_owned());
        Subscribe::subscribe(connected, "late.jobs").await
    }
}

impl IntoSource for LateJobs {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for LateJobs {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("late.jobs"))
    }
}

struct Work;

impl Handle<Receipt> for Work {
    async fn handle(
        &self,
        _job: &Receipt,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        Ok(())
    }
}

#[subscriber("late.plan", reply("late.jobs"))]
async fn plan(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[tokio::test]
async fn an_envelope_learnt_after_startup_is_asked_at_the_publish_and_told_once() {
    let captured = Captured::default();
    let _installed = captured.install();
    let layer = Signing::default();
    let learnt = Learnt::default();
    let app = RustStream::new(info())
        .publish_layer(layer.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(plan)
                .out_reply(LearningPublish(learnt.clone()))
                .include(subscriber(LateJobs(learnt.clone()), Work).build())
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    drive(&tb, &["late.plan", "late.plan", "late.plan"]).await;

    tb.broker::<MemoryBroker>()
        .subscriber("late.jobs")
        .assert_called(3);
    assert_eq!(layer.0.sorted(), Vec::<String>::new());
    assert_eq!(
        captured.lines_with(LEFT_OUT_AT_STARTUP),
        Vec::<String>::new()
    );
    let told = captured.lines_with(LEFT_OUT_OF_A_PUBLISH);
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("layer=Signing"), "{}", told[0]);
    assert!(told[0].contains("destination=late.jobs"), "{}", told[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_is_judged_by_the_name_the_message_has_when_it_reaches_it() {
    let (away, back) = (Signing::default(), Signing::default());
    let learnt = Learnt::default();
    let bare = ["bare.moved", "bare.reply.out"].map(str::to_owned);
    learnt.0.lock().expect("learnt").extend(bare);
    let app = RustStream::new(info())
        .publish_layer(away.clone())
        .publish_layer(Rename("names.reply.out", "bare.moved"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer_headered)
                .out_reply(LearningPublish(learnt.clone()))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    drive(&tb, &["left.headered.reply"]).await;
    assert_eq!(published_to(&tb, "bare.moved").len(), 1);
    assert_eq!(away.0.sorted(), Vec::<String>::new());

    let app = RustStream::new(info())
        .publish_layer(back.clone())
        .publish_layer(Rename("bare.reply.out", "names.back"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).out_reply(LearningPublish(learnt.clone()))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    drive(&tb, &["left.reply"]).await;
    assert_eq!(published_to(&tb, "names.back").len(), 1);
    assert_eq!(back.0.sorted(), ["names.back"]);
}

#[tokio::test(start_paused = true)]
async fn a_layer_that_renames_in_the_middle_changes_what_the_next_one_is_judged_by() {
    let (first, second) = (Signing::default(), Signing::default());
    let learnt = Learnt::default();
    let bare = ["bare.moved", "bare.reply.out"].map(str::to_owned);
    learnt.0.lock().expect("learnt").extend(bare);
    // The layer added last runs first, so `second` is added before the rename.
    let app = RustStream::new(info())
        .publish_layer(second.clone())
        .publish_layer(Rename("names.reply.out", "bare.moved"))
        .publish_layer(first.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer_headered)
                .out_reply(LearningPublish(learnt.clone()))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    drive(&tb, &["left.headered.reply"]).await;
    assert_eq!(first.0.sorted(), ["names.reply.out"]);
    assert_eq!(second.0.sorted(), Vec::<String>::new());
    assert_eq!(published_to(&tb, "bare.moved").len(), 1);

    let (first, second) = (Signing::default(), Signing::default());
    let app = RustStream::new(info())
        .publish_layer(second.clone())
        .publish_layer(Rename("bare.reply.out", "names.back"))
        .publish_layer(first.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).out_reply(LearningPublish(learnt.clone()))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    drive(&tb, &["left.reply"]).await;
    assert_eq!(first.0.sorted(), Vec::<String>::new());
    assert_eq!(second.0.sorted(), ["names.back"]);
    assert_eq!(published_to(&tb, "names.back").len(), 1);
}

/// Counts what it was asked about the envelope of a name.
#[derive(Clone)]
struct Asked(MemoryPublisher, Arc<AtomicUsize>);

impl Publisher for Asked {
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

    fn carries_headers(&self, _destination: &str) -> bool {
        self.1.fetch_add(1, Ordering::SeqCst);
        true
    }
}

#[derive(Clone)]
struct AskedPublish(Arc<AtomicUsize>);

impl PublishPolicy<ConnectedMemoryBroker> for AskedPublish {
    type Live = Asked;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<Asked, PairError> {
        Ok(Asked(connected.publisher(), self.0))
    }
}

/// How often the publisher was asked while one reply went out, under the layers `under` adds.
macro_rules! questions_per_reply {
    ($($layer:expr),*) => {{
        let asked = Arc::new(AtomicUsize::new(0));
        let app = RustStream::new(info())
            $(.publish_layer($layer))*
            .with_broker(MemoryBroker::new(), |b| {
                b.include(answer).out_reply(AskedPublish(Arc::clone(&asked)))
            });
        let tb = TestApp::start(app).await.expect("startup failed");
        drive(&tb, &["left.reply"]).await;
        let at_first = asked.load(Ordering::SeqCst);
        drive(&tb, &["left.reply"]).await;
        asked.load(Ordering::SeqCst) - at_first
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_publisher_is_asked_once_a_message_and_again_after_a_new_name() {
    let signing = Signing::default;
    let without = questions_per_reply!();
    let bare_alone = questions_per_reply!(Frame(b'a'), Frame(b'b'));
    let three = questions_per_reply!(signing(), signing(), signing());
    // The layer added last runs first, so the new name lies between two header layers.
    let renamed = questions_per_reply!(
        signing(),
        Rename("bare.reply.out", "names.renamed"),
        signing(),
        signing()
    );

    assert_eq!(bare_alone, without);
    assert_eq!(three, without + 1);
    assert_eq!(renamed, without + 2);
}

fn list(seen: &Seen) -> PublishDynStack {
    let layers: [Arc<dyn PublishDynLayer>; 2] =
        [Arc::new(Frame(b'f')), Arc::new(SigningInList(seen.clone()))];
    PublishDynStack::new(layers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_leaves_out_its_header_layers_alone() {
    let (bare, named) = (Seen::default(), Seen::default());
    let app = RustStream::new(info())
        .publish_layer(list(&bare))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).out_reply(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    drive(&tb, &["left.reply"]).await;
    assert_eq!(
        published_to(&tb, "bare.reply.out"),
        [br#"{"id":7}f"#.to_vec()]
    );
    assert_eq!(bare.sorted(), Vec::<String>::new());

    let app = RustStream::new(info())
        .publish_layer(list(&named))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out_reply(UnbasedByNamePublish)
                .include(answer_headered)
                .out_reply(UnbasedByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    drive(&tb, &["left.reply", "left.headered.reply"]).await;
    assert_eq!(
        published_to(&tb, "bare.reply.out"),
        [br#"{"id":7}f"#.to_vec()]
    );
    assert_eq!(named.sorted(), ["names.reply.out"]);
}

#[track_caller]
fn assert_told(lines: &[String], layer: &str, subscription: &str, destination: &str, what: &str) {
    let needles = [
        format!("layer={layer}"),
        format!("subscription={subscription}"),
        format!("destination={destination}"),
        format!("publishes={what}"),
    ];
    let told = lines
        .iter()
        .filter(|line| needles.iter().all(|needle| line.contains(needle)))
        .count();
    assert_eq!(told, 1, "{needles:?} in {lines:#?}");
}

#[tokio::test(start_paused = true)]
async fn the_startup_warns_once_of_each_layer_and_destination_left_out() {
    let captured = Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(info())
        .publish_layer(Signing::default())
        .publish_layer(Frame(b'f'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out_reply(UnbasedByNamePublish)
                .include(answer_headered)
                .out_reply(UnbasedByNamePublish)
                .include(forward)
                .out(Sent, BarePublish)
                .include(copied)
                .out_retry(UnbasedByNamePublish)
                .include(spend_headered)
                .max_attempts(nonzero!(1u32))
                .dead_letter("bare.dead")
                .out_retry(UnbasedByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    drive(
        &tb,
        &["left.reply", "left.slot", "bare.copied", "left.spent.names"],
    )
    .await;
    tb.advance(DELAY).await.expect("the copy");

    let lines = captured.lines_with(LEFT_OUT_AT_STARTUP);
    assert_eq!(lines.len(), 4, "{lines:#?}");
    assert_told(
        &lines,
        "Signing",
        "left.reply",
        "bare.reply.out",
        "its replies",
    );
    assert_told(
        &lines,
        "Signing",
        "bare.copied",
        "bare.copied",
        "its retry copies",
    );
    assert_told(
        &lines,
        "Signing",
        "left.spent.names",
        "bare.dead",
        "its dead letters",
    );
    let slot = lines
        .iter()
        .filter(|line| line.contains("publishes=its slot `Sent`"))
        .count();
    assert_eq!(slot, 1, "{lines:#?}");
    // Everything left out was told at startup, so the publishes say nothing.
    assert_eq!(
        captured.lines_with(LEFT_OUT_OF_A_PUBLISH),
        Vec::<String>::new()
    );
}
