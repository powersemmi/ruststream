//! A service generic over its broker compiles over a reply, an `Out` slot with and without a
//! transform, and retry copies, mounted on the broker and through a router: with no publish layer without a word about headers in its bounds,
//! and under a layer once it says that the envelope of its publisher has headers.
#[path = "../../support/bare_queue.rs"]
mod bare_queue;

use bare_queue::{BareBroker, LendBroker, Trace};
use ruststream::memory::prelude::*;
use ruststream::metrics::Metrics;
use ruststream::runtime::{ContextKind, Outgoing as Message, PublishTransform, Reads};
use ruststream::{
    AddressedCopies, Connected, DefaultPublish, Headered, PayloadForm, PublishPolicy, Publisher,
    SendBroker, Subscribe,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}
#[derive(Serialize, Outgoing)]
struct Receipt {
    id: u64,
}
#[derive(Serialize, Outgoing)]
#[outgoing(name = "mirrored")]
struct Mirrored {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Mirrored)]
struct Mirror;

/// Reads and writes nothing, so it mounts over any broker.
#[derive(Clone)]
struct Untouched;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Untouched {
    type Destination = Reads;

    fn apply(&self, _: &mut Message<'_>, _: &mut Option<Options>, _: &K::View<'_>) {}
}

#[subscriber("orders", reply("receipts"))]
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}
#[subscriber("mirror")]
async fn mirror(order: &Order, Out(out): Out<impl Publisher, Mirror>) -> HandlerOutcome {
    match out.message(&Mirrored { id: order.id }).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}
#[subscriber("transformed")]
async fn transformed(order: &Order, Out(out): Out<impl Publisher, Mirror>) -> HandlerOutcome {
    match out.message(&Mirrored { id: order.id }).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}
#[subscriber("audit")]
async fn audit(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn routed<B>() -> impl RouterDef<B>
where
    B: SendBroker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync + 'static,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + Sync + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher + Send + Sync + 'static,
{
    Router::new()
        .include(confirm)
        .include(mirror)
        .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
        .include(transformed)
        .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
        .transform(Untouched)
        .include(audit)
        .out_retry(<Connected<B> as DefaultPublish>::Policy::default())
        .build()
}
fn without_a_layer<B>(broker: B) -> impl App
where
    B: SendBroker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync + 'static,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + Sync + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher + Send + Sync + 'static,
{
    RustStream::new(AppInfo::new("a", "1")).with_broker(broker, |b| {
        b.include_router(routed::<B>())
            .include(confirm)
            .include(mirror)
            .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
            .include(transformed)
            .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
            .transform(Untouched)
            .include(audit)
            .out_retry(<Connected<B> as DefaultPublish>::Policy::default())
    })
}
fn under_the_metrics_layer<B>(broker: B, metrics: &Metrics) -> impl App
where
    B: SendBroker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync + 'static,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + Sync + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher<Payload: PayloadForm<Envelope = Headered>> + Send + Sync + 'static,
{
    RustStream::new(AppInfo::new("a", "1"))
        .publish_layer(metrics.publish_layer())
        .with_broker(broker, |b| {
            b.include_router(routed::<B>())
                .include(confirm)
                .include(mirror)
                .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
                .include(transformed)
                .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
                .transform(Untouched)
                .include(audit)
                .out_retry(<Connected<B> as DefaultPublish>::Policy::default())
        })
}
fn under_a_header_layer<B>(broker: B) -> impl App
where
    B: SendBroker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync + 'static,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + Sync + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher<Payload: PayloadForm<Envelope = Headered>> + Send + Sync + 'static,
{
    RustStream::new(AppInfo::new("a", "1"))
        .publish_layer(Trace)
        .with_broker(broker, |b| {
            b.include_router(routed::<B>())
                .include(confirm)
                .include(mirror)
                .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
                .include(transformed)
                .out(Mirror, <Connected<B> as DefaultPublish>::Policy::default())
                .transform(Untouched)
                .include(audit)
                .out_retry(<Connected<B> as DefaultPublish>::Policy::default())
        })
}

fn main() {
    let metrics = Metrics::new().expect("a registry of its own takes every series");
    let _ = without_a_layer(MemoryBroker::new());
    let _ = without_a_layer(BareBroker::default());
    let _ = under_the_metrics_layer(MemoryBroker::new(), &metrics);
    let _ = under_the_metrics_layer(LendBroker::default(), &metrics);
    let _ = under_a_header_layer(MemoryBroker::new());
    let _ = under_a_header_layer(LendBroker::default());
}
