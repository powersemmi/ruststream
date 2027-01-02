//! What the memory of a left out layer is shared by: the clones of one mount's slot, and no two
//! mounts.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};
use ruststream::runtime::PublishLayer;
use ruststream::testing::TestApp;
use ruststream::{FromFramework, OutgoingFor, PairError, PublishOutcome};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::left_out_mounts::{
    ByNamePolicy, LEFT_OUT, LEFT_OUT_OF_A_PUBLISH, Signed, info, signing_list,
};
use crate::bare_queue::BarePublish;
use crate::common::{Order, Receipt};
use crate::log_capture::Captured;
use crate::retry::envelope::CountedQueue;

/// A publisher that learns after startup that the `late.` names hold no headers, so a publish is
/// what tells of them.
#[derive(Clone)]
struct Late(MemoryPublisher, Arc<AtomicBool>);

impl Publisher for Late {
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
        !(self.1.load(Ordering::Relaxed) && destination.starts_with("late."))
    }
}

#[derive(Clone, Default)]
struct LatePublish(Arc<AtomicBool>);

impl PublishPolicy<ConnectedMemoryBroker> for LatePublish {
    type Live = Late;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Late, PairError>> {
        ready(Ok(Late(connected.publisher(), self.0)))
    }
}

#[derive(Outgoing, Serialize, Deserialize, JsonSchema)]
struct Open {
    id: u32,
}

#[derive(OutSlot)]
#[publishes(Open)]
struct Forward;

/// Publishes through a clone of its slot, to a name startup does not know.
#[subscriber("two.cloned.a")]
async fn cloned_a(order: &Order, Out(to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    let to = to.clone();
    let message = Open { id: order.id };
    match to.message(&message).to("bare.audit").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber("two.cloned.b")]
async fn cloned_b(order: &Order, Out(to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    let to = to.clone();
    let message = Open { id: order.id };
    match to.message(&message).to("bare.audit").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber("two.direct.a")]
async fn direct_a(order: &Order, Out(to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    let message = Open { id: order.id };
    match to.message(&message).to("bare.audit").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber("two.direct.b")]
async fn direct_b(order: &Order, Out(to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    let message = Open { id: order.id };
    match to.message(&message).to("bare.audit").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// [`cloned_a`], written without the macro.
struct Cloning;

impl<P> Handle<Order, (), Outs<(P,)>> for Cloning
where
    P: OutEntry<Forward, Wire: Publisher> + Clone,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let to = outs.get(Forward).clone();
        let message = Open { id: order.id };
        let sent = to.message(&message).to("bare.audit").publish().await;
        sent.map_err(|_| HandlerOutcome::drop())
    }
}

#[subscriber("two.reply.a", reply("late.reply"))]
async fn reply_a(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("two.reply.b", reply("late.reply"))]
async fn reply_b(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("two.batch.a", reply("late.batch"))]
async fn batch_a(orders: &[Order]) -> Vec<Receipt> {
    orders.iter().map(|o| Receipt { id: o.id }).collect()
}

#[subscriber("two.batch.b", reply("late.batch"))]
async fn batch_b(orders: &[Order]) -> Vec<Receipt> {
    orders.iter().map(|o| Receipt { id: o.id }).collect()
}

#[derive(Outgoing, Serialized)]
#[outgoing(name = "late.ready")]
struct Ready(Vec<u8>);

#[subscriber("two.ready.a", reply)]
async fn ready_a(order: &Order) -> Ready {
    Ready(order.id.to_be_bytes().to_vec())
}

#[subscriber("two.ready.b", reply)]
async fn ready_b(order: &Order) -> Ready {
    Ready(order.id.to_be_bytes().to_vec())
}

#[subscriber(CountedQueue::new("two.spent.a"))]
async fn spend_a(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.b"))]
async fn spend_b(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.batch.a"))]
async fn spend_batch_a(orders: &[Order]) -> HandlerOutcome {
    let _ = orders;
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.batch.b"))]
async fn spend_batch_b(orders: &[Order]) -> HandlerOutcome {
    let _ = orders;
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.reply.a"), reply("two.answers"))]
async fn spend_reply_a(_order: &Order) -> Result<Receipt, HandlerOutcome> {
    Err(HandlerOutcome::retry())
}

#[subscriber(CountedQueue::new("two.spent.reply.b"), reply("two.answers"))]
async fn spend_reply_b(_order: &Order) -> Result<Receipt, HandlerOutcome> {
    Err(HandlerOutcome::retry())
}

#[subscriber(CountedQueue::new("two.spent.slot.a"))]
async fn spend_slot_a(_order: &Order, Out(_to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.slot.b"))]
async fn spend_slot_b(_order: &Order, Out(_to): Out<impl Publisher, Forward>) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.slot.batch.a"))]
async fn spend_slot_batch_a(
    _orders: &[Order],
    Out(_to): Out<impl Publisher, Forward>,
) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(CountedQueue::new("two.spent.slot.batch.b"))]
async fn spend_slot_batch_b(
    _orders: &[Order],
    Out(_to): Out<impl Publisher, Forward>,
) -> HandlerOutcome {
    HandlerOutcome::retry()
}

/// Spends the first delivery, and answers the rest.
fn spend_first(deliveries: &AtomicU32) -> Result<(), HandlerOutcome> {
    if deliveries.fetch_add(1, Ordering::Relaxed) == 0 {
        Err(HandlerOutcome::retry())
    } else {
        Ok(())
    }
}

static ANSWERED: AtomicU32 = AtomicU32::new(0);
static ANSWERED_READY: AtomicU32 = AtomicU32::new(0);
static ANSWERED_BATCH: AtomicU32 = AtomicU32::new(0);

#[subscriber(CountedQueue::new("own.reply"), reply("late.own"))]
async fn own_reply(order: &Order) -> Result<Receipt, HandlerOutcome> {
    spend_first(&ANSWERED)?;
    Ok(Receipt { id: order.id })
}

#[subscriber(CountedQueue::new("own.ready"), reply)]
async fn own_ready(order: &Order) -> Result<Ready, HandlerOutcome> {
    spend_first(&ANSWERED_READY)?;
    Ok(Ready(order.id.to_be_bytes().to_vec()))
}

#[subscriber(CountedQueue::new("own.batch"), reply("late.own"))]
async fn own_batch(orders: &[Order]) -> Result<Vec<Receipt>, HandlerOutcome> {
    spend_first(&ANSWERED_BATCH)?;
    Ok(orders.iter().map(|o| Receipt { id: o.id }).collect())
}

/// Starts `app`, teaches the publisher that the `late.` names hold no headers, sends three rounds
/// to `subscriptions` and counts what startup and the publishes said of the layers left out.
async fn told(
    app: impl App<State = ()>,
    late: &LatePublish,
    subscriptions: &[&str],
) -> (usize, usize) {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = TestApp::start(app).await.expect("startup failed");
    late.0.store(true, Ordering::Relaxed);
    for _ in 0..3 {
        for to in subscriptions {
            tb.message(&Order { id: 7 })
                .to(*to)
                .publish()
                .await
                .expect("publish failed");
        }
        tb.settle().await.expect("settle failed");
        tb.advance(Duration::from_secs(1))
            .await
            .expect("advance failed");
    }
    (
        captured.lines_with(LEFT_OUT).len(),
        captured.lines_with(LEFT_OUT_OF_A_PUBLISH).len(),
    )
}

/// Three orders through the clones of one slot, under `layer`.
async fn told_of_clones<L>(layer: L) -> [(usize, usize); 2]
where
    L: PublishLayer + Clone + 'static,
{
    let declared = RustStream::new(info())
        .publish_layer(layer.clone())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(cloned_a).out(Forward, ByNamePolicy)
        });
    let manual =
        RustStream::new(info())
            .publish_layer(layer)
            .with_broker(MemoryBroker::new(), |b| {
                b.include(subscriber("two.manual", Cloning).build())
                    .out(Forward, BarePublish)
            });
    let late = LatePublish::default();
    [
        told(declared, &late, &["two.cloned.a"]).await,
        told(manual, &late, &["two.manual"]).await,
    ]
}

#[tokio::test(start_paused = true)]
async fn the_clones_of_a_slot_are_told_of_a_name_once() {
    assert_eq!(told_of_clones(Signed).await, [(0, 1), (0, 1)]);
}

#[tokio::test(start_paused = true)]
async fn the_clones_of_a_slot_are_told_once_by_a_listed_layer() {
    assert_eq!(told_of_clones(signing_list()).await, [(0, 1), (0, 1)]);
}

/// The two mounts of `app` publish to one destination, and each says so itself.
macro_rules! two_mounts {
    ($late:ident, $layer:expr, |$b:ident| $mounts:expr, $subscriptions:expr) => {{
        let $late = LatePublish::default();
        let app = RustStream::new(info())
            .publish_layer($layer)
            .with_broker(MemoryBroker::new(), |$b| $mounts);
        told(app, &$late, $subscriptions).await
    }};
}

#[tokio::test(start_paused = true)]
async fn two_slots_are_told_of_one_name_each() {
    for told in [
        two_mounts!(
            late,
            Signed,
            |b| b
                .include(direct_a)
                .out(Forward, ByNamePolicy)
                .include(direct_b)
                .out(Forward, ByNamePolicy),
            &["two.direct.a", "two.direct.b"]
        ),
        two_mounts!(
            late,
            signing_list(),
            |b| b
                .include(direct_a)
                .out(Forward, ByNamePolicy)
                .include(direct_b)
                .out(Forward, ByNamePolicy),
            &["two.direct.a", "two.direct.b"]
        ),
    ] {
        assert_eq!(told, (0, 2));
    }
}

#[tokio::test(start_paused = true)]
async fn two_replies_are_told_of_one_name_each() {
    for layered in [false, true] {
        let told = if layered {
            two_mounts!(
                late,
                signing_list(),
                |b| b
                    .include(reply_a)
                    .out_reply(late.clone())
                    .include(reply_b)
                    .out_reply(late.clone()),
                &["two.reply.a", "two.reply.b"]
            )
        } else {
            two_mounts!(
                late,
                Signed,
                |b| b
                    .include(reply_a)
                    .out_reply(late.clone())
                    .include(reply_b)
                    .out_reply(late.clone()),
                &["two.reply.a", "two.reply.b"]
            )
        };
        assert_eq!(told, (0, 2), "a list: {layered}");
    }
}

#[tokio::test(start_paused = true)]
async fn two_batch_replies_are_told_of_one_name_each() {
    let told = two_mounts!(
        late,
        Signed,
        |b| b
            .include(batch_a.batch(nonzero!(4)))
            .out_reply(late.clone())
            .include(batch_b.batch(nonzero!(4)))
            .out_reply(late.clone()),
        &["two.batch.a", "two.batch.b"]
    );
    assert_eq!(told, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn two_ready_replies_are_told_of_one_name_each() {
    let told = two_mounts!(
        late,
        Signed,
        |b| b
            .include(ready_a)
            .out_reply(late.clone())
            .include(ready_b)
            .out_reply(late.clone()),
        &["two.ready.a", "two.ready.b"]
    );
    assert_eq!(told, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn two_dead_letters_are_told_of_one_name_each() {
    let told = two_mounts!(
        late,
        Signed,
        |b| b
            .include(spend_a)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .include(spend_b)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone()),
        &["two.spent.a", "two.spent.b"]
    );
    assert_eq!(told, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn two_batch_dead_letters_are_told_of_one_name_each() {
    let told = two_mounts!(
        late,
        Signed,
        |b| b
            .include(spend_batch_a.batch(nonzero!(4)))
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .include(spend_batch_b.batch(nonzero!(4)))
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone()),
        &["two.spent.batch.a", "two.spent.batch.b"]
    );
    assert_eq!(told, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn two_replying_subscriptions_dead_letters_are_told_of_one_name_each() {
    let told = two_mounts!(
        late,
        Signed,
        |b| b
            .include(spend_reply_a)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .include(spend_reply_b)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone()),
        &["two.spent.reply.a", "two.spent.reply.b"]
    );
    assert_eq!(told, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn two_slot_subscriptions_dead_letters_are_told_of_one_name_each() {
    let single = two_mounts!(
        late,
        Signed,
        |b| b
            .include(spend_slot_a)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .out(Forward, ByNamePolicy)
            .include(spend_slot_b)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .out(Forward, ByNamePolicy),
        &["two.spent.slot.a", "two.spent.slot.b"]
    );
    let batches = two_mounts!(
        late,
        Signed,
        |b| b
            .include(spend_slot_batch_a.batch(nonzero!(4)))
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .out(Forward, ByNamePolicy)
            .include(spend_slot_batch_b.batch(nonzero!(4)))
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.dead")
            .out_retry(late.clone())
            .out(Forward, ByNamePolicy),
        &["two.spent.slot.batch.a", "two.spent.slot.batch.b"]
    );
    assert_eq!([single, batches], [(0, 2), (0, 2)]);
}

/// The replies of one subscription and its dead letters are two publishers, each with a memory of
/// its own.
#[tokio::test(start_paused = true)]
async fn a_reply_and_a_dead_letter_of_one_mount_are_told_of_one_name_each() {
    let single = two_mounts!(
        late,
        Signed,
        |b| b
            .include(own_reply)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.own")
            .out_retry(late.clone())
            .out_reply(late.clone()),
        &["own.reply"]
    );
    let ready = two_mounts!(
        late,
        Signed,
        |b| b
            .include(own_ready)
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.ready")
            .out_retry(late.clone())
            .out_reply(late.clone()),
        &["own.ready"]
    );
    let batch = two_mounts!(
        late,
        Signed,
        |b| b
            .include(own_batch.batch(nonzero!(4)))
            .max_attempts(nonzero!(1u32))
            .dead_letter("late.own")
            .out_retry(late.clone())
            .out_reply(late.clone()),
        &["own.batch"]
    );
    assert_eq!([single, ready, batch], [(0, 2); 3]);
}
