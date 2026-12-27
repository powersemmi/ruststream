//! The panic policy over every batch form, beside elements that did not decode, and when the
//! panic happens while the batch is being settled.

use crate::carrying::{Row, Rows};
use crate::common::{self, Order, Wire};
use crate::log_capture::Captured;

use super::batch_panic::{Tripped, ids, panic_once};
use super::policy::Strict;

use std::convert::Infallible;
use std::future::ready;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryMessage, MemorySeeker, MemorySubscriber};
use ruststream::testing::TestApp;
use ruststream::{
    AckError, AddressedCopies, BatchStream, BatchSubscriber, RedeliveryAddress,
    RedeliveryAddressed, Seekable, Settle, Subscribe, Subscriber, SubscriptionSource,
};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

/// A retaining bus that already holds `payloads` on `name`, so the opening replay delivers them
/// as one batch.
async fn holding(name: &str, payloads: &[&str]) -> MemoryBroker<Retaining> {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(32)));
    let publisher = broker.publisher();
    for payload in payloads {
        publisher
            .message(&Wire::of(payload.as_bytes()))
            .to(name)
            .publish()
            .await
            .expect("publish");
    }
    broker
}

const ORDERS: [&str; 3] = [r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":3}"#];
const ROWS: [&str; 3] = ["1:ann", "2:bob", "3:cyd"];
const FRAMES: [&str; 3] = ["first", "second", "third"];

macro_rules! start {
    ($broker:expr, |$scope:ident| $mount:expr) => {{
        let app = RustStream::new(AppInfo::new("batch-panic", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(Tripped::default()))
            .with_broker($broker, |$scope| $mount);
        TestApp::start(app).await.expect("startup failed")
    }};
}

macro_rules! replay {
    ($handler:ident) => {
        $handler
            .batch(nonzero!(8))
            .start_at(MemoryPosition::start())
    };
}

/// The one call of `name` panicked and was dropped whole, so nothing came back.
fn dropped_in_one_call(tb: &TestApp<Tripped>, name: &str) {
    tb.broker::<MemoryBroker<Retaining>>()
        .subscriber(name)
        .assert_called_once()
        .panicked()
        .settled(HandlerOutcome::drop());
    tb.assert_running();
}

// Forms.

#[subscriber("frames", on_failure(panic = drop))]
async fn frames_dropped(
    _frames: &[Strict<'_>],
    ctx: &mut Context<'_, (), Tripped>,
) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_self_deserializing_batch_is_dropped_whole() {
    let tb = start!(holding("frames", &FRAMES).await, |b| b
        .include(replay!(frames_dropped)));
    tb.settle().await.expect("the batch settles");

    dropped_in_one_call(&tb, "frames");
}

#[subscriber(Rows::new("rows"), on_failure(panic = drop))]
async fn rows_dropped(_rows: &[Row], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_lent_batch_is_dropped_whole() {
    let tb = start!(holding("rows", &ROWS).await, |b| b
        .include(replay!(rows_dropped)));
    tb.settle().await.expect("the batch settles");

    dropped_in_one_call(&tb, "rows");
}

#[subscriber(Rows::new("rows"), on_failure(panic = retry))]
async fn rows_retried(_rows: &[Row], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_lent_batch_is_retried_whole() {
    let tb = start!(holding("rows", &ROWS).await, |b| b
        .include(replay!(rows_retried)));
    tb.settle().await.expect("both calls settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("rows");
    let expected = [Row::new(1, "ann"), Row::new(2, "bob"), Row::new(3, "cyd")];
    assert_eq!(
        subscriber.received_values::<Row>(),
        [expected.clone(), expected].concat()
    );
    subscriber.assert_called(2).settled(HandlerOutcome::ack());
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema, Outgoing)]
struct Receipt {
    id: u32,
}

#[derive(OutSlot)]
#[publishes(Receipt)]
struct Journal;

#[subscriber("journaled", on_failure(panic = drop))]
async fn journaled(
    orders: &[Order],
    ctx: &mut Context<'_, (), Tripped>,
    Out(journal): Out<impl Publisher, Journal>,
) -> HandlerOutcome {
    journal
        .message(&Receipt { id: orders[0].id })
        .to("journal")
        .publish()
        .await
        .expect("the journal takes the entry");
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_batch_with_a_slot_is_dropped_whole_and_keeps_what_it_published() {
    let tb = start!(holding("journaled", &ORDERS).await, |b| b
        .include(replay!(journaled))
        .out(Journal, Publish));
    tb.settle().await.expect("the batch settles");

    dropped_in_one_call(&tb, "journaled");
    tb.broker::<MemoryBroker<Retaining>>()
        .published::<Receipt>("journal")
        .assert_called_once()
        .with(&Receipt { id: 1 });
}

#[subscriber("answered", reply("answered.out"), on_failure(panic = drop))]
async fn answered(orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> Vec<Receipt> {
    panic_once(ctx);
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[tokio::test]
async fn a_replying_batch_is_dropped_whole_without_a_reply() {
    let tb = start!(holding("answered", &ORDERS).await, |b| b
        .include(replay!(answered))
        .out(Reply, Publish));
    tb.settle().await.expect("the batch settles");

    dropped_in_one_call(&tb, "answered");
    tb.broker::<MemoryBroker<Retaining>>()
        .published::<Receipt>("answered.out")
        .assert_not_called();
}

#[tokio::test]
async fn a_transactionally_replying_batch_is_dropped_whole_without_a_reply() {
    let tb = start!(holding("answered", &ORDERS).await, |b| b
        .include(replay!(answered))
        .out(Reply, Publish)
        .transactional());
    tb.settle().await.expect("the batch settles");

    dropped_in_one_call(&tb, "answered");
    tb.broker::<MemoryBroker<Retaining>>()
        .published::<Receipt>("answered.out")
        .assert_not_called();
}

// An element that did not decode beside a panic: the decode policy settles it, the panic policy
// the rest. A requeued element would be refused, and logged, a second time.

#[subscriber("orders", on_failure(decode = drop, panic = retry))]
async fn orders_beside(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_codec_refusal_keeps_the_decode_policy_beside_a_retried_panic() {
    let captured = Captured::default();
    let _installed = captured.install();
    let payloads = [ORDERS[0], "not json", ORDERS[2]];
    let tb = start!(holding("orders", &payloads).await, |b| b
        .include(replay!(orders_beside)));
    tb.settle().await.expect("both calls settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("orders");
    assert_eq!(ids(&subscriber.batches()), [[1, 3], [1, 3]]);
    subscriber.settled(HandlerOutcome::ack());
    assert_eq!(
        captured.lines_with("codec decode failed").len(),
        1,
        "{}",
        captured.text()
    );
}

#[subscriber("frames", on_failure(decode = skip, panic = retry))]
async fn frames_beside(
    _frames: &[Strict<'_>],
    ctx: &mut Context<'_, (), Tripped>,
) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_refused_frame_keeps_the_decode_policy_beside_a_retried_panic() {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = start!(holding("frames", &["first", "", "third"]).await, |b| b
        .include(replay!(frames_beside)));
    tb.settle().await.expect("both calls settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("frames");
    assert_eq!(
        subscriber.batches_raw(),
        [[b"first".as_slice(), b"third".as_slice()]; 2],
    );
    subscriber.assert_called(2).settled(HandlerOutcome::ack());
    assert_eq!(
        captured.lines_with("payload construction failed").len(),
        1,
        "{}",
        captured.text()
    );
}

#[subscriber(Rows::new("rows"), on_failure(decode = drop, panic = retry))]
async fn rows_beside(_rows: &[Row], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_gone_row_keeps_the_decode_policy_beside_a_retried_panic() {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = start!(holding("rows", &["1:ann", "gone", "3:cyd"]).await, |b| b
        .include(replay!(rows_beside)));
    tb.settle().await.expect("both calls settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("rows");
    let good = [Row::new(1, "ann"), Row::new(3, "cyd")];
    assert_eq!(
        subscriber.received_values::<Row>(),
        [good.clone(), good].concat()
    );
    subscriber.assert_called(2).settled(HandlerOutcome::ack());
    assert_eq!(
        captured.lines_with("carries no value").len(),
        1,
        "{}",
        captured.text()
    );
}

#[subscriber("orders", on_failure(decode = drop, panic = fail_fast))]
async fn orders_fail_fast(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber("frames", on_failure(decode = drop, panic = fail_fast))]
async fn frames_fail_fast(
    _frames: &[Strict<'_>],
    ctx: &mut Context<'_, (), Tripped>,
) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber(Rows::new("rows"), on_failure(decode = drop, panic = fail_fast))]
async fn rows_fail_fast(_rows: &[Row], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

fn stopped_by_the_panic(tb: &TestApp<Tripped>) {
    tb.assert_shut_down();
    let failure = tb.run_result().expect_err("the panic stops the service");
    assert!(
        failure.to_string().contains("batch handler panicked"),
        "{failure}"
    );
}

#[tokio::test]
async fn a_fail_fast_panic_beside_a_refusal_stops_the_service() {
    let tb = start!(holding("orders", &[ORDERS[0], "not json"]).await, |b| b
        .include(replay!(orders_fail_fast)));
    let _ = tb.settle().await;
    stopped_by_the_panic(&tb);

    let tb = start!(holding("frames", &["first", ""]).await, |b| b
        .include(replay!(frames_fail_fast)));
    let _ = tb.settle().await;
    stopped_by_the_panic(&tb);

    let tb = start!(holding("rows", &["1:ann", "gone"]).await, |b| b
        .include(replay!(rows_fail_fast)));
    let _ = tb.settle().await;
    stopped_by_the_panic(&tb);
}

// A panic while the batch is being settled.

/// Where the source's own delivery panics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The first `ack` of the payload.
    AckOnce(&'static str),
    /// The first read of the payload's redelivery count.
    CountOnce(&'static str),
    /// The first `nack` of the payload.
    NackOnce(&'static str),
    /// Every `ack` and `nack`.
    EverySettle,
}

/// A subject of the in-memory bus whose deliveries panic as [`Fault`] says.
#[derive(Debug, Clone)]
struct Faulty {
    fault: Fault,
    tripped: Arc<AtomicBool>,
}

impl Faulty {
    fn new() -> Self {
        Self {
            fault: Fault::EverySettle,
            tripped: Arc::default(),
        }
    }
}

impl SubscriptionSource<ConnectedMemoryBroker<Retaining>> for Faulty {
    type Subscriber = FaultySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "faulty"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker<Retaining>,
    ) -> Result<FaultySubscriber, MemoryError> {
        Ok(FaultySubscriber {
            inner: Subscribe::subscribe(connected, "faulty").await?,
            source: self,
        })
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker<Retaining>> for Faulty {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker<Retaining>,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new("faulty")))
    }
}

struct FaultySubscriber {
    inner: MemorySubscriber<Retaining>,
    source: Faulty,
}

impl Subscriber for FaultySubscriber {
    type Message = FaultyDelivery;
    type Error = Infallible;

    fn stream(&mut self) -> impl Stream<Item = Result<FaultyDelivery, Infallible>> + Send + '_ {
        let source = self.source.clone();
        self.inner.stream().map(move |delivery| {
            delivery.map(|inner| FaultyDelivery {
                inner,
                source: source.clone(),
            })
        })
    }
}

impl BatchSubscriber for FaultySubscriber {
    type Batch = Vec<FaultyDelivery>;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Vec<FaultyDelivery>, Error = Infallible> + Send + '_ {
        let source = self.source.clone();
        common::Reading::new(self.inner.batches(size), move |inner| FaultyDelivery {
            inner,
            source: source.clone(),
        })
    }
}

impl Seekable for FaultySubscriber {
    type Seeker = MemorySeeker;

    fn seeker(&self) -> MemorySeeker {
        self.inner.seeker()
    }
}

struct FaultyDelivery {
    inner: MemoryMessage<Retaining>,
    source: Faulty,
}

impl FaultyDelivery {
    /// Panics where the fault names this payload and has not panicked yet.
    fn trip(&self, payload: &str) {
        if self.inner.payload() == payload.as_bytes()
            && !self.source.tripped.swap(true, Ordering::SeqCst)
        {
            panic!("the settlement of {payload} breaks");
        }
    }
}

impl IncomingMessage for FaultyDelivery {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }

    fn redelivery_count(&self) -> Option<u64> {
        if let Fault::CountOnce(payload) = self.source.fault {
            self.trip(payload);
        }
        self.inner.redelivery_count()
    }
}

impl Settle for FaultyDelivery {
    async fn ack(self) -> Result<(), AckError> {
        match self.source.fault {
            Fault::AckOnce(payload) => self.trip(payload),
            Fault::EverySettle => panic!("every settlement breaks"),
            Fault::CountOnce(_) | Fault::NackOnce(_) => {}
        }
        self.inner.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        match self.source.fault {
            Fault::NackOnce(payload) => self.trip(payload),
            Fault::EverySettle => panic!("every settlement breaks"),
            Fault::AckOnce(_) | Fault::CountOnce(_) => {}
        }
        self.inner.nack(requeue).await
    }
}

#[subscriber(Faulty::new(), on_failure(panic = drop))]
async fn faulty_acks(_orders: &[Order]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Asks for a retry on its first batch and acks every later one.
#[subscriber(Faulty::new(), on_failure(panic = drop))]
async fn faulty_retries(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    if ctx.state().first() {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

macro_rules! faulty {
    ($handler:ident, $fault:expr, $tripped:ident) => {{
        let tripped = Arc::clone(&$tripped);
        $handler
            .batch(nonzero!(8))
            .map_source(|_| Faulty {
                fault: $fault,
                tripped,
            })
            .start_at(MemoryPosition::start())
    }};
}

#[tokio::test]
async fn a_panicking_ack_leaves_no_delivery_of_the_batch_unsettled() {
    let tripped = Arc::new(AtomicBool::new(false));
    let tb = start!(holding("faulty", &ORDERS).await, |b| b.include(faulty!(
        faulty_acks,
        Fault::AckOnce(ORDERS[1]),
        tripped
    )));
    tb.settle().await.expect("both calls settle");
    assert!(tripped.load(Ordering::SeqCst), "the fault was reached");

    // The delivery the broken `ack` took comes back alone: 1 is acked, 3 was settled by the
    // panic policy.
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("faulty");
    assert_eq!(ids(&subscriber.batches()), [vec![1, 2, 3], vec![2]]);
    tb.assert_running();
}

#[tokio::test]
async fn a_panic_before_a_settle_takes_the_delivery_leaves_it_to_the_panic_policy() {
    let tripped = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&tripped);
    let app = RustStream::new(AppInfo::new("faulty", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Tripped::default()))
        .with_broker(holding("faulty", &ORDERS).await, |b| {
            b.include(faulty!(
                faulty_retries,
                Fault::CountOnce(ORDERS[1]),
                tripped
            ))
            .max_attempts(nonzero!(5u32))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    tb.settle().await.expect("both calls settle");
    assert!(seen.load(Ordering::SeqCst), "the fault was reached");

    // 1 was retried by the handler; the policy dropped 2 and 3.
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("faulty");
    assert_eq!(ids(&subscriber.batches()), [vec![1, 2, 3], vec![1]]);
    tb.assert_running();
}

#[tokio::test]
async fn a_panicking_settlement_of_a_refused_element_still_settles_the_rest() {
    let captured = Captured::default();
    let _installed = captured.install();
    let tripped = Arc::new(AtomicBool::new(false));
    let payloads = [ORDERS[0], "not json", ORDERS[2]];
    let tb = start!(holding("faulty", &payloads).await, |b| b.include(faulty!(
        faulty_acks,
        Fault::NackOnce("not json"),
        tripped
    )));
    tb.settle().await.expect("the batches settle");
    assert!(tripped.load(Ordering::SeqCst), "the fault was reached");

    // The good ones are dropped by the panic policy; only the refused one comes back, once.
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker
        .subscriber("faulty")
        .assert_called_once()
        .panicked()
        .settled(HandlerOutcome::drop());
    assert_eq!(
        captured.lines_with("codec decode failed").len(),
        2,
        "{}",
        captured.text()
    );
    tb.assert_running();
}

/// A settle that always panics takes the subscription's loop down: the service fails like on any
/// panic outside a handler. The harness's count of deliveries in flight never drains then, so the
/// wait for quiescence has a limit of its own.
#[tokio::test(start_paused = true)]
async fn a_settlement_that_panics_every_time_fails_the_service() {
    let tripped = Arc::new(AtomicBool::new(false));
    let tb = start!(holding("faulty", &ORDERS).await, |b| b.include(faulty!(
        faulty_acks,
        Fault::EverySettle,
        tripped
    )));
    let _ = timeout(Duration::from_secs(1), tb.settle()).await;

    tb.assert_shut_down();
    let failure = tb.run_result().expect_err("the service fails");
    assert!(failure.to_string().contains("faulty"), "{failure}");
}
