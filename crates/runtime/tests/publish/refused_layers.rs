//! A header layer over a destination the types cannot see to be without headers is refused when the
//! app starts.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::iter::once;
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
use ruststream::{FromFramework, OutgoingFor, PairError, PublishOutcome, nonzero};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::bare_queue::BarePublish;
use crate::common::{Order, Receipt};
use crate::copied_queue::Queue;

/// Picks the envelope by the destination's name: `bare.` names have no headers.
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

impl OwnedTransactions for ByName {
    type Transaction = <MemoryPublisher as OwnedTransactions>::Transaction;

    async fn transaction(&self) -> Result<Self::Transaction, Self::Error> {
        self.0.transaction().await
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

/// Writes a header.
#[derive(Clone)]
struct Signed;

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
fn signing_list() -> PublishDynStack {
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

fn info() -> AppInfo {
    AppInfo::new("refused", "0.1.0")
}

/// The whole chain of the error startup stops with.
async fn refusal(app: impl App) -> String {
    let error = TestApp::start(app)
        .await
        .expect_err("the app is refused at startup");
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
}

/// The sentence every refusal opens with.
fn expected(layer: &str, subscription: &str, destination: &str, publishes: &str) -> String {
    format!(
        "subscription `{subscription}`: publish layer `{layer}` needs headers, and the \
         publisher of {publishes} writes no headers to {destination}."
    )
}

#[track_caller]
fn assert_refusal(text: &str, subscription: &str, destination: &str, publishes: &str) {
    assert_refusal_of("Signed", text, subscription, destination, publishes);
}

#[track_caller]
fn assert_refusal_of(
    layer: &str,
    text: &str,
    subscription: &str,
    destination: &str,
    publishes: &str,
) {
    let opening = expected(layer, subscription, destination, publishes);
    assert!(text.contains(&opening), "{text}");
    assert!(text.contains("`BarePublishLayer`"), "{text}");
    let reply = publishes == "its replies";
    let slot = publishes.starts_with("its slot ");
    let step = if reply {
        "with `.out_reply(..)`, or remove the `.publish_layer(..)`."
    } else if slot {
        "with `.out(..)`, or remove the `.publish_layer(..)`."
    } else {
        "with `.out_retry(..)`, or remove the `.publish_layer(..)`."
    };
    assert!(text.contains(step), "{text}");
    let copies = "A subscription has a publisher for its retry copies and dead letters even where \
                  its handler never retries: the one `.out_retry(..)` names, or the broker's default";
    assert_eq!(text.contains(copies), !reply && !slot, "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_to_a_name_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).out(Reply, ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.requests",
        "`bare.receipts`",
        "its replies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_reply_to_a_name_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer_batch.batch(nonzero!(8)))
                .out(Reply, ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.batch",
        "`bare.batch.receipts`",
        "its replies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_copies_of_a_consumed_queue_without_headers_are_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(consume).out_retry(ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "bare.consumed",
        "`bare.consumed`",
        "its retry copies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_letter_name_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(spend)
                .max_attempts(nonzero!(1u32))
                .dead_letter("bare.dead")
                .out_retry(ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.spent",
        "`bare.dead`",
        "its dead letters",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_layer_serves_the_same_names() {
    let app = RustStream::new(info())
        .publish_layer(Framed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer)
                .out(Reply, ByNamePolicy)
                .include(answer_batch.batch(nonzero!(8)))
                .out(Reply, ByNamePolicy)
                .include(consume)
                .out_retry(ByNamePolicy)
                .include(spend)
                .max_attempts(nonzero!(1u32))
                .dead_letter("bare.dead")
                .out_retry(ByNamePolicy)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for to in ["refused.requests", "refused.batch"] {
        tb.message(&Order { id: 7 })
            .to(to)
            .publish()
            .await
            .expect("publish failed");
    }
    tb.message(&Order { id: 7 })
        .to("refused.spent")
        .with_headers(once(("x-delivery-count", "1")).collect::<HeaderMap>())
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("settle failed");

    let broker = tb.broker::<MemoryBroker>();
    for name in ["bare.receipts", "bare.batch.receipts"] {
        broker
            .published::<Order>(name)
            .assert_called_once()
            .with_raw(br#"{"id":7}f"#);
    }
    broker
        .published::<Order>("bare.dead")
        .assert_called_once()
        .with_raw(br#"{"id":7}f"#);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_layer_runs_over_names_with_headers() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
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
        .assert_called_once();
    assert_eq!(
        sent.messages()[0].headers().get_str("x-signed"),
        Some("yes")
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_app_layer_over_a_router_with_a_reply_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| b.include_router(replies()));

    assert_refusal(
        &refusal(app).await,
        "refused.headered",
        "`refused.receipts`",
        "its replies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_a_transform_names_is_judged_by_the_envelope_of_its_publisher() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| b.include_router(redirected()));

    assert_refusal(
        &refusal(app).await,
        "refused.headered",
        "the name its publish transform chooses",
        "its replies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_app_layer_over_a_router_with_a_consumed_queue_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| b.include_router(consumers()));

    assert_refusal(
        &refusal(app).await,
        "refused.orders",
        "`refused.orders`",
        "its retry copies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_router_layer_over_a_merged_router_is_refused() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include_router(Router::new().publish_layer(Signed).merge(merged()))
    });

    assert_refusal(
        &refusal(app).await,
        "refused.headered",
        "`refused.receipts`",
        "its replies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_that_publishes_to_a_name_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record).out(Audit, ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.slot",
        "`bare.audit`",
        "its slot `Audit`",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_refusal_names_the_slot_that_is_at_fault() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_both)
                .out(Journal, ByNamePolicy)
                .out(Audit, ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.slots",
        "`bare.audit`",
        "its slot `Audit`",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_of_owned_transactions_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_owned).out(Audit, ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.owned",
        "`bare.audit`",
        "its slot `Audit`",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_layer_serves_a_slot_without_headers() {
    let app = RustStream::new(info())
        .publish_layer(Framed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record).out(Audit, ByNamePolicy)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 7 })
        .to("refused.slot")
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("settle failed");

    tb.broker::<MemoryBroker>()
        .published::<Order>("bare.audit")
        .assert_called_once()
        .with_raw(br#"{"id":7}f"#);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_set_with_a_name_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(Signed)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record_listed).out(Mixed, ByNamePolicy)
        });

    assert_refusal(
        &refusal(app).await,
        "refused.listed",
        "`bare.audit`",
        "its slot `Mixed`",
    );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_header_layer_over_a_reply_without_headers_is_refused_by_its_own_name() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer).out(Reply, BarePublish)
        });

    assert_refusal_of(
        "SignedInList",
        &refusal(app).await,
        "refused.requests",
        "`bare.receipts`",
        "its replies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_header_layer_over_a_slot_without_headers_is_refused_by_its_own_name() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(record).out(Audit, BarePublish)
        });

    assert_refusal_of(
        "SignedInList",
        &refusal(app).await,
        "refused.slot",
        "`bare.audit`",
        "its slot `Audit`",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_header_layer_over_copies_without_headers_is_refused_by_its_own_name() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(consume).out_retry(BarePublish)
        });

    assert_refusal_of(
        "SignedInList",
        &refusal(app).await,
        "bare.consumed",
        "`bare.consumed`",
        "its retry copies",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_app_list_over_a_router_with_a_reply_without_headers_is_refused() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| b.include_router(replies()));

    assert_refusal_of(
        "SignedInList",
        &refusal(app).await,
        "refused.headered",
        "`refused.receipts`",
        "its replies",
    );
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

/// The refusal of a slot whose destinations startup does not know.
#[track_caller]
fn assert_unplaced_refusal(text: &str, subscription: &str, slot: &str) {
    let sentences = format!(
        "subscription `{subscription}`: publish layer `SignedInList` needs headers, and the \
         publisher of its slot `{slot}` writes no headers. Name a publisher that writes headers \
         with `.out(..)`, or remove the `.publish_layer(..)`."
    );
    assert!(text.contains(&sentences), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_slot_whose_names_the_caller_states_names_no_destination() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(forward).out(Forward, BarePublish)
        });

    assert_unplaced_refusal(&refusal(app).await, "refused.forward", "Forward");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_slot_a_transform_names_names_no_destination() {
    let app = RustStream::new(info())
        .publish_layer(signing_list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(forward)
                .out(Forward, BarePublish)
                .transform(Rerouted)
        });

    assert_unplaced_refusal(&refusal(app).await, "refused.forward", "Forward");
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
