//! What a header layer is left out of where the mount is more than one publisher over one name:
//! a router's chain, a list built at run time, a slot of several types.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ruststream::FromRef;
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishContext, PublishDynLayer,
    PublishDynNext, PublishDynStack, PublishLayer, PublishNext, PublishPipeline, SlotContext,
};
use ruststream::testing::TestApp;
use ruststream::{FromFramework, OutgoingFor, PairError, PublishOutcome};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::bare_queue::BarePublish;
use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;
use crate::log_capture::Captured;

/// Picks the envelope by the destination's name: `bare.` names have no headers.
#[derive(Clone)]
pub(super) struct ByName(MemoryPublisher);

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

impl OwnedTransactions for ByName {
    type Transaction = <MemoryPublisher as OwnedTransactions>::Transaction;

    async fn transaction(&self) -> Result<Self::Transaction, Self::Error> {
        self.0.transaction().await
    }
}

#[derive(Clone, Copy)]
pub(super) struct ByNamePolicy;

impl PublishPolicy<ConnectedMemoryBroker> for ByNamePolicy {
    type Live = ByName;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(ByName(connected.publisher())))
    }
}

/// Writes a header.
#[derive(Clone)]
pub(super) struct Signed;

impl PublishLayer for Signed {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("x-signed", "yes");
        next.run(out).await
    }
}

/// Writes no header.
#[derive(Clone)]
struct Framed;

impl BarePublishLayer for Framed {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.payload_mut().extend_from_slice(b"f");
        next.run(out).await
    }
}

/// Writes a header, from a list built at run time.
struct SignedInList;

impl PublishDynLayer for SignedInList {
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishDynNext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a>> {
        out.headers_mut().insert("x-signed", "yes");
        next.run(out)
    }
}

/// Writes no header.
#[derive(Clone)]
struct Tailed;

impl BarePublishLayer for Tailed {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.payload_mut().extend_from_slice(b"t");
        next.run(out).await
    }
}

/// A list with a header layer behind one that writes none.
pub(super) fn signing_list() -> PublishDynStack {
    let layers: [Arc<dyn PublishDynLayer>; 2] = [Arc::new(Framed), Arc::new(SignedInList)];
    PublishDynStack::new(layers)
}

/// Names the destination of a reply.
#[derive(Clone)]
struct Redirected;

impl<C, Options> PublishTransform<ForReply<C>, Options> for Redirected {
    type Destination = Names;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        _cx: &PublishContext<'_, C>,
    ) {
        out.set_name("refused.redirected");
    }
}

#[subscriber("refused.requests", reply("bare.receipts"))]
async fn answer(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("refused.batch", reply("bare.batch.receipts"))]
async fn answer_batch(orders: &[Order]) -> Vec<Receipt> {
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[subscriber("refused.headered", reply("refused.receipts"))]
async fn answer_headered(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber(Queue { name: "bare.consumed" })]
async fn consume(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(Queue { name: "refused.spent" })]
async fn spend(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(Queue { name: "refused.orders" })]
async fn accept(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[derive(Outgoing, Serialize, Deserialize, JsonSchema)]
#[outgoing(name = "bare.audit")]
struct BareAudit {
    id: u32,
}

#[derive(Outgoing, Serialize, Deserialize, JsonSchema)]
#[outgoing(name = "refused.audit")]
struct Audited {
    id: u32,
}

#[derive(Outgoing, Serialize, Deserialize, JsonSchema)]
#[outgoing(name = "refused.journal")]
struct Journaled {
    id: u32,
}

#[derive(OutSlot)]
#[publishes(BareAudit)]
struct Audit;

#[derive(OutSlot)]
#[publishes(Journaled)]
struct Journal;

#[derive(OutSlot)]
#[publishes(Audited, BareAudit)]
struct Mixed;

#[derive(OutSlot)]
#[publishes(Audited)]
struct Headers;

#[subscriber("refused.slot")]
async fn record(order: &Order, Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    if audit
        .message(&BareAudit { id: order.id })
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber("refused.slots")]
async fn record_both(
    _order: &Order,
    Out(_journal): Out<impl Publisher, Journal>,
    Out(_audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("refused.narrowed")]
async fn record_narrowed(
    order: &Order,
    Out(mixed): Out<impl Publisher, Mixed, Audited>,
) -> HandlerOutcome {
    if mixed
        .message(&Audited { id: order.id })
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber("refused.headers")]
async fn record_headered(
    order: &Order,
    Out(headers): Out<impl Publisher, Headers>,
) -> HandlerOutcome {
    if headers
        .message(&Audited { id: order.id })
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

#[subscriber("refused.listed")]
async fn record_listed(
    _order: &Order,
    Out(_mixed): Out<impl Publisher, Mixed, (Audited, BareAudit)>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("refused.owned")]
async fn record_owned(
    _order: &Order,
    Out(_audit): Out<impl OwnedTransactions, Audit>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

pub(super) fn info() -> AppInfo {
    AppInfo::new("refused", "0.1.0")
}

/// What the startup says of a layer it leaves out.
pub(super) const LEFT_OUT: &str = "should be a `BarePublishLayer`";

/// Starts `app` and hands back the test app with what startup said of the layers left out.
async fn started(app: impl App<State = ()>) -> (TestApp<()>, Vec<String>) {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = TestApp::start(app).await.expect("startup failed");
    let lines = captured.lines_with(LEFT_OUT);
    (tb, lines)
}

/// The one line about `subscription`'s `publishes`, naming `layer`, with `destination` where
/// startup knows one.
#[track_caller]
fn assert_told(
    lines: &[String],
    layer: &str,
    subscription: &str,
    destination: Option<&str>,
    publishes: &str,
) {
    let needles = [
        format!("layer={layer} "),
        format!("subscription={subscription} "),
        format!("publishes={publishes}"),
    ];
    let told: Vec<_> = lines
        .iter()
        .filter(|line| needles.iter().all(|needle| line.contains(needle)))
        .collect();
    assert_eq!(told.len(), 1, "{needles:?} in {lines:#?}");
    match destination {
        Some(name) => assert!(
            told[0].contains(&format!("destination={name}")),
            "{}",
            told[0]
        ),
        None => assert!(!told[0].contains("destination="), "{}", told[0]),
    }
}

async fn send(tb: &TestApp<()>, to: &str) {
    tb.message(&Order { id: 7 })
        .to(to)
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("settle failed");
}

/// The one message at `name`, which carries no header of a left out layer.
#[track_caller]
fn assert_arrived_unsigned(tb: &TestApp<()>, name: &str) {
    let sent = tb
        .broker::<MemoryBroker>()
        .published::<Order>(name)
        .assert_called_once();
    assert_eq!(
        sent.messages()[0].headers().get_str("x-signed"),
        None,
        "a left out layer writes nothing"
    );
}

fn replies() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(answer_headered)
        .out(Reply, BarePublish)
        .build()
}

fn redirected() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(answer_headered)
        .out(Reply, BarePublish)
        .transform(Redirected)
        .build()
}

fn consumers() -> impl RouterDef<MemoryBroker> {
    Router::new().include(accept).out_retry(BarePublish).build()
}

fn merged() -> Router<MemoryBroker, impl RouterDef<MemoryBroker>> {
    Router::new()
        .include(answer_headered)
        .out(Reply, BarePublish)
        .build()
}

#[tokio::test(start_paused = true)]
async fn the_app_layer_is_left_out_of_a_router_reply_and_its_copies() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(replies()).include_router(consumers())
        });
    let (tb, lines) = started(app).await;
    assert_eq!(lines.len(), 2, "{lines:#?}");
    assert_told(
        &lines,
        "Signed",
        "refused.headered",
        Some("refused.receipts"),
        "its replies",
    );
    assert_told(
        &lines,
        "Signed",
        "refused.orders",
        Some("refused.orders"),
        "its retry copies",
    );
    send(&tb, "refused.headered").await;
    assert_arrived_unsigned(&tb, "refused.receipts");
}

#[tokio::test(start_paused = true)]
async fn a_reply_a_transform_names_is_judged_by_the_envelope_of_its_publisher() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| b.include_router(redirected()));
    let (tb, lines) = started(app).await;
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert_told(&lines, "Signed", "refused.headered", None, "its replies");
    send(&tb, "refused.headered").await;
    assert_arrived_unsigned(&tb, "refused.redirected");
}

#[tokio::test(start_paused = true)]
async fn a_router_layer_is_left_out_of_a_merged_router() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include_router(Router::new().publish_layer(Signed).merge(merged()))
    });
    let (tb, lines) = started(app).await;
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert_told(
        &lines,
        "Signed",
        "refused.headered",
        Some("refused.receipts"),
        "its replies",
    );
    send(&tb, "refused.headered").await;
    assert_arrived_unsigned(&tb, "refused.receipts");
}

#[tokio::test(start_paused = true)]
async fn startup_names_the_slot_the_layer_is_left_out_of() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_both)
                .out(Journal, ByNamePolicy)
                .out(Audit, ByNamePolicy)
        });
    let (_tb, lines) = started(app).await;
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert_told(
        &lines,
        "Signed",
        "refused.slots",
        Some("bare.audit"),
        "its slot `Audit`",
    );
}

#[tokio::test(start_paused = true)]
async fn a_slot_of_owned_transactions_is_told_of() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_owned).out(Audit, ByNamePolicy)
        });
    let (_tb, lines) = started(app).await;
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert_told(
        &lines,
        "Signed",
        "refused.owned",
        Some("bare.audit"),
        "its slot `Audit`",
    );
}

#[tokio::test(start_paused = true)]
async fn a_listed_set_is_told_of_each_name_without_headers() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_listed).out(Mixed, ByNamePolicy)
        });
    let (_tb, lines) = started(app).await;
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert_told(
        &lines,
        "Signed",
        "refused.listed",
        Some("bare.audit"),
        "its slot `Mixed`",
    );
}

#[tokio::test(start_paused = true)]
async fn a_listed_layer_is_named_by_its_own_name_wherever_it_is_left_out() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(replies())
                .include(answer)
                .out(Reply, BarePublish)
                .include(record)
                .out(Audit, BarePublish)
                .include(consume)
                .out_retry(BarePublish)
        });
    let (_tb, lines) = started(app).await;
    assert_eq!(lines.len(), 4, "{lines:#?}");
    for (subscription, destination, publishes) in [
        ("refused.requests", "bare.receipts", "its replies"),
        ("refused.slot", "bare.audit", "its slot `Audit`"),
        ("bare.consumed", "bare.consumed", "its retry copies"),
        ("refused.headered", "refused.receipts", "its replies"),
    ] {
        assert_told(
            &lines,
            "SignedInList",
            subscription,
            Some(destination),
            publishes,
        );
    }
}

/// A slot whose destinations startup does not know is told of once, with none.
#[tokio::test(start_paused = true)]
async fn a_slot_of_names_stated_by_its_caller_or_a_transform_is_told_without_one() {
    let stated = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(forward).out(Forward, BarePublish)
        });
    let named = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(forward)
                .out(Forward, BarePublish)
                .transform(Rerouted)
        });
    for (tb, lines) in [started(stated).await, started(named).await] {
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert_told(
            &lines,
            "SignedInList",
            "refused.forward",
            None,
            "its slot `Forward`",
        );
        drop(tb);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_layer_runs_over_a_slot_of_names_with_headers() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_headered)
                .out(Headers, ByNamePolicy)
                .include(record_narrowed)
                .out(Mixed, ByNamePolicy)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for to in ["refused.headers", "refused.narrowed"] {
        tb.message(&Order { id: 7 })
            .to(to)
            .publish()
            .await
            .expect("publish failed");
    }
    tb.settle().await.expect("settle failed");

    let sent = tb
        .broker::<MemoryBroker>()
        .published::<Order>("refused.audit")
        .assert_called(2);
    for message in sent.messages() {
        assert_eq!(message.headers().get_str("x-signed"), Some("yes"));
    }
}

/// A policy the broker refuses to pair.
struct Unpaired;

impl PublishPolicy<ConnectedMemoryBroker> for Unpaired {
    type Live = MemoryPublisher;

    fn pair(
        self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<MemoryPublisher, PairError>> {
        ready(Err(PairError::from_boxed("refused to pair".into())))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_that_cannot_pair_stops_startup_with_the_pairing_error() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(record).out(Audit, Unpaired)
    });

    let error = TestApp::start(app).await.expect_err("the slot cannot pair");
    let mut cause: Option<&(dyn Error + 'static)> = Some(&error);
    while let Some(next) = cause {
        if next.is::<PairError>() {
            return;
        }
        cause = next.source();
    }
    panic!("no PairError under {error:?}");
}

#[derive(Outgoing, Serialize, Deserialize, JsonSchema)]
struct Addressed {
    id: u32,
}

#[derive(OutSlot)]
#[publishes(Addressed)]
struct Forward;

#[subscriber("refused.forward")]
async fn forward(order: &Order, Out(to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    let message = Addressed { id: order.id };
    match to.message(&message).to("bare.forwarded").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// Names the destination of a slot.
#[derive(Clone)]
struct Rerouted;

impl<Options> PublishTransform<ForSlot, Options> for Rerouted {
    type Destination = Names;

    fn apply(&self, out: &mut Outgoing<'_>, _: &mut Option<Options>, _: &SlotContext<'_>) {
        out.set_name("bare.rerouted");
    }
}

const REDELIVERY: Duration = Duration::from_secs(1);

#[derive(Clone, Default, FromRef)]
struct Redelivered {
    once: Arc<AtomicBool>,
}

/// Asks for one redelivery, so this process publishes one retry copy.
#[subscriber(Queue { name: "bare.again" })]
async fn redeliver_once(_order: &Order, State(once): State<Arc<AtomicBool>>) -> HandlerOutcome {
    if once.swap(true, Ordering::SeqCst) {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::retry_after(REDELIVERY)
    }
}

/// Publishes over a reply, a slot and a retry copy, each through a publisher declared without
/// headers, and reads the payload each arrived with.
async fn assert_list_serves_publishers_without_headers(list: PublishDynStack, suffix: &str) {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Redelivered::default()))
        .publish_layer(list)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out(Reply, BarePublish)
                .include(record)
                .out(Audit, BarePublish)
                .include(redeliver_once)
                .out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for to in ["refused.requests", "refused.slot", "bare.again"] {
        tb.message(&Order { id: 7 })
            .to(to)
            .publish()
            .await
            .expect("publish failed");
    }
    tb.settle().await.expect("settle failed");
    tb.advance(REDELIVERY).await.expect("advance failed");

    let sent = format!(r#"{{"id":7}}{suffix}"#);
    let broker = tb.broker::<MemoryBroker>();
    for name in ["bare.receipts", "bare.audit"] {
        broker
            .published::<Order>(name)
            .assert_called_once()
            .with_raw(sent.as_bytes());
    }
    // The test's own publish, then the copy.
    let copies = broker.published::<Order>("bare.again").assert_called(2);
    assert_eq!(copies.messages()[1].payload(), sent.as_bytes(), "the copy");
}

#[tokio::test(start_paused = true)]
async fn an_empty_list_serves_publishers_without_headers() {
    assert_list_serves_publishers_without_headers(PublishDynStack::new([]), "").await;
}

#[tokio::test(start_paused = true)]
async fn a_list_of_bare_layers_runs_in_order_over_publishers_without_headers() {
    let layers: [Arc<dyn PublishDynLayer>; 2] = [Arc::new(Framed), Arc::new(Tailed)];
    assert_list_serves_publishers_without_headers(PublishDynStack::new(layers), "ft").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mixed_list_runs_every_layer_over_a_name_with_headers() {
    let layers: [Arc<dyn PublishDynLayer>; 3] =
        [Arc::new(Framed), Arc::new(SignedInList), Arc::new(Tailed)];
    let app = RustStream::new(info())
        .publish_layer(PublishDynStack::new(layers))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer_headered).out(Reply, ByNamePolicy)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 7 })
        .to("refused.headered")
        .publish()
        .await
        .expect("publish failed");

    let sent = tb
        .broker::<MemoryBroker>()
        .published::<Order>("refused.receipts")
        .assert_called_once()
        .with_raw(br#"{"id":7}ft"#);
    assert_eq!(
        sent.messages()[0].headers().get_str("x-signed"),
        Some("yes")
    );
}

/// What a publish says of a layer it leaves out.
pub(super) const LEFT_OUT_OF_A_PUBLISH: &str = "is left out of the publish";

/// [`record`], written without the macro, so startup does not know that its slot publishes.
struct Recording;

impl<P> Handle<Order, (), Outs<(P,)>> for Recording
where
    P: OutEntry<Audit, Wire: Publisher>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let audit = BareAudit { id: order.id };
        let sent = outs.get(Audit).message(&audit).publish().await;
        sent.map_err(|_| HandlerOutcome::drop())
    }
}

/// Starts `app`, sends three orders to `subscription` and counts what startup and the publishes
/// said of the layers left out.
async fn told_of_three(app: impl App<State = ()>, subscription: &str) -> (usize, usize) {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = TestApp::start(app).await.expect("startup failed");
    for _ in 0..3 {
        send(&tb, subscription).await;
    }
    let sent = tb
        .broker::<MemoryBroker>()
        .published::<Order>("bare.audit")
        .assert_called(3);
    assert!(
        sent.messages()
            .iter()
            .all(|m| m.headers().get_str("x-signed").is_none()),
        "a left out layer writes nothing"
    );
    (
        captured.lines_with(LEFT_OUT).len(),
        captured.lines_with(LEFT_OUT_OF_A_PUBLISH).len(),
    )
}

/// Three orders through a hand-written slot under `layer`.
macro_rules! manual_under {
    ($layer:expr) => {
        told_of_three(
            RustStream::new(info())
                .publish_layer($layer)
                .with_broker(MemoryBroker::new(), |b| {
                    b.include(subscriber("refused.manual", Recording).build())
                        .out(Audit, BarePublish)
                }),
            "refused.manual",
        )
        .await
    };
}

/// Three orders through a slot `#[subscriber]` declares, under `layer`.
macro_rules! declared_under {
    ($layer:expr) => {
        told_of_three(
            RustStream::new(info())
                .publish_layer($layer)
                .with_broker(MemoryBroker::new(), |b| {
                    b.include(record).out(Audit, BarePublish)
                }),
            "refused.slot",
        )
        .await
    };
}

#[tokio::test]
async fn a_hand_written_slot_without_headers_is_told_of_once_by_its_first_publish() {
    assert_eq!(manual_under!(Signed), (0, 1));
    assert_eq!(manual_under!(signing_list()), (0, 1));
}

#[tokio::test]
async fn a_macro_slot_without_headers_is_told_of_at_startup_alone() {
    assert_eq!(declared_under!(Signed), (1, 0));
    assert_eq!(declared_under!(signing_list()), (1, 0));
}
