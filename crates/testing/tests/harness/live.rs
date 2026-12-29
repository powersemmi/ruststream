//! The harness in live mode: the same app a test starts in process, against brokers connected
//! through their ordinary `connect`.
//!
//! The in-memory broker stands for a running stand here. Its `connect` is its real connection,
//! the harness installs nothing into it, and a delayed redelivery runs on its own timer, which is
//! the position a networked broker is in.

use std::convert::Infallible;
use std::error::Error;
use std::future::{self, ready};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::one_at_a_time::OneAtATime;
use futures::{Stream, StreamExt};
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryMessage, MemoryPublish,
    MemoryPublisher, MemorySource, MemorySubscriber,
};
use ruststream::runtime::{
    AppInfo, Context, FailurePolicies, FailurePolicy, Handle, HandlerOutcome, Identity, IntoSource,
    PublishError, PublishExt, RustStream, SubscriberSettings, subscriber as subscription,
};
use ruststream::testing::{TestApp, TestError};
use ruststream::{
    AckError, AddressedCopies, Broker, Buffered, HeaderMap, IncomingMessage, Name, Outgoing,
    RedeliveryAddress, RedeliveryAddressed, Settle, Subscriber, SubscriptionSource, nonzero,
    subscriber,
};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::time;
use tokio::time::Instant;

/// Short, so the live tests spend little real time on it; what matters is that it passes on the
/// broker's own timer.
const RETRY_DELAY: Duration = Duration::from_millis(200);

#[derive(Debug, Outgoing, Serialize, Deserialize, PartialEq)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

#[derive(Debug, Outgoing, Serialize, Deserialize, PartialEq)]
#[outgoing(name = "receipts")]
struct Receipt {
    id: u64,
}

/// The service's state: how many orders it has seen.
#[derive(Default)]
struct Seen(AtomicU32);

/// Asks for the first order again after a delay, and answers every later one with a receipt.
#[subscriber("orders", reply)]
async fn accept(order: &Order, ctx: &mut Context<'_, (), Seen>) -> Result<Receipt, HandlerOutcome> {
    if ctx.state().0.fetch_add(1, Ordering::SeqCst) == 0 {
        return Err(HandlerOutcome::retry_after(RETRY_DELAY));
    }
    Ok(Receipt { id: order.id })
}

#[subscriber("receipts")]
async fn file(receipt: &Receipt) -> HandlerOutcome {
    let _ = receipt.id;
    HandlerOutcome::ack()
}

/// The app `main` would run.
fn app() -> RustStream<Identity, Seen> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Seen::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(accept).out_reply(MemoryPublish).include(file)
        })
}

/// A first delivery asks to come back, the broker's own timer brings it round after the delay,
/// and the second delivery answers: a live `advance` lets the time pass for real and waits for
/// what fell due.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_redelivery_live() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live(app()).await?;
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 7 })
        .publish()
        .await?;
    tb.broker::<MemoryBroker>()
        .subscriber("orders")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(RETRY_DELAY));

    tb.advance(RETRY_DELAY).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("orders")
        .assert_called(2);
    tb.broker::<MemoryBroker>()
        .published::<Receipt>("receipts")
        .assert_called_once()
        .with(&Receipt { id: 7 });
    tb.broker::<MemoryBroker>()
        .subscriber("receipts")
        .assert_called_once()
        .with(&Receipt { id: 7 });
    tb.shutdown().await?;
    Ok(())
}

// A paused clock would fire a network client's timeouts at once, so the live start refuses it and
// says what to do instead.
#[tokio::test(start_paused = true)]
async fn a_live_start_refuses_a_paused_clock() {
    match TestApp::start_live(app()).await {
        Err(TestError::PausedClock) => {}
        other => panic!(
            "expected the paused clock refused, got {:?}",
            other.map(|_| ())
        ),
    }
}

/// A job, which the test sends wherever it is being run.
#[derive(Debug, Outgoing, Serialize, Deserialize)]
struct Job {
    id: u64,
}

/// Holds the delivery longer than the deadline the test starts the harness with.
#[subscriber("slow")]
async fn slow(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    // The scenario is a handler that outlives the deadline, not a wait for synchronisation.
    time::sleep(Duration::from_secs(2)).await;
    HandlerOutcome::ack()
}

// Past the deadline a live settle stops waiting and says what it was waiting on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_settle_that_outlasts_the_deadline_says_so() {
    let app = RustStream::new(AppInfo::new("slow", "0.1.0"))
        .shutdown_timeout(Duration::from_millis(10))
        .with_broker(MemoryBroker::new(), |b| b.include(slow));
    let tb = TestApp::start_live_within(app, Duration::from_millis(100))
        .await
        .expect("start");

    let err = tb
        .broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("slow")
        .publish()
        .await
        .expect_err("the handler outlives the deadline");
    let message = err.to_string();
    assert!(message.contains("did not settle within 100ms"), "{message}");
    assert!(
        message.contains("subscription \"slow\" handled 0 of 1 deliveries"),
        "{message}"
    );
}

/// Takes orders in batches that stay open far longer than any test runs, so a delivery waits in the
/// buffer with no handler running: a settle that waits for it runs out of its deadline.
#[subscriber(Buffered::<OneAtATime<Name>>::new(OneAtATime(Name::new("orders")))
    .max_wait(Duration::from_secs(3600)))]
async fn take_orders_lingering(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

/// Why a startup hook could not announce itself.
#[derive(Debug, thiserror::Error)]
#[error("the announcement failed: {0}")]
struct AnnounceError(String);

/// Two brokers of one app, each with an `orders` subscription, west's holding its batch open; a
/// startup hook of the east scope announces itself on west's `orders`, through a publisher it pairs
/// from a token itself.
fn announcing_app() -> RustStream {
    let west = MemoryBroker::new().bindable();
    let to_west = west.bind(MemoryPublish);
    RustStream::new(AppInfo::new("announcing", "0.1.0"))
        .with_broker_labeled("east", MemoryBroker::new(), |b| {
            b.after_startup(MemoryPublish, async move |_east: MemoryPublisher| {
                let publisher = to_west
                    .live()
                    .await
                    .map_err(|err| AnnounceError(err.to_string()))?;
                publisher
                    .message(&Order { id: 0 })
                    .publish()
                    .await
                    .map_err(|err| AnnounceError(err.to_string()))
            })
            .include(take_order)
        })
        .with_broker_labeled("west", west, |b| {
            b.include(take_orders_lingering.batch(nonzero!(8)))
        })
}

/// What a startup hook publishes is the service's own publishing, like a publisher it holds: a
/// live harness neither lists it on the hook's broker nor waits on that broker's subscriptions
/// for it, so the settle returns at once rather than at its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_startup_hook_publish_is_not_awaited() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live_within(announcing_app(), Duration::from_secs(1)).await?;
    tb.settle().await?;
    tb.broker_named("east")
        .subscriber("orders")
        .assert_not_called();
    tb.broker_named("east")
        .published::<Order>("orders")
        .assert_not_called();
    tb.broker_named("west")
        .published::<Order>("orders")
        .assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

/// Takes an order.
#[subscriber("orders")]
async fn take_order(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

/// Why the start below fails: a readiness check that never passes.
#[derive(Debug, thiserror::Error)]
#[error("the readiness check never passed")]
struct NotReady;

/// An app whose start fails after its broker connected and its subscription opened.
fn failing_app(broker: MemoryBroker) -> RustStream {
    RustStream::new(AppInfo::new("failing", "0.1.0"))
        .after_startup(async move |_state| Err::<(), _>(NotReady))
        .with_broker(broker, |b| b.include(take_order))
}

/// A failing `after_startup` fails the start with the hook's own error, and the start shuts down
/// what it connected, in either mode: the broker refuses a publish afterwards, as it does once the
/// service has shut it down.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_start_shuts_its_brokers_down() {
    for live in [false, true] {
        let broker = MemoryBroker::new();
        let app = failing_app(broker.clone());
        let started = if live {
            TestApp::start_live(app).await
        } else {
            TestApp::start(app).await
        };
        match started {
            Err(TestError::Startup(source)) => assert_eq!(
                source.to_string(),
                "the readiness check never passed",
                "the hook's own error is the start's (live: {live})",
            ),
            other => panic!(
                "expected the start to fail (live: {live}), got {:?}",
                other.map(|_| ())
            ),
        }

        let late = broker.publisher().message(&Order { id: 1 }).publish().await;
        assert!(
            late.is_err(),
            "the broker a failed start connected is still up (live: {live})",
        );
    }
}

/// Holds its delivery far longer than any test runs.
#[subscriber("stuck")]
async fn stuck(job: &Job, ctx: &mut Context<'_, (), Arc<()>>) -> HandlerOutcome {
    let _ = (job.id, ctx.state());
    // The scenario is a handler that outlives the shutdown timeout, not a wait for
    // synchronisation.
    time::sleep(Duration::from_secs(3600)).await;
    HandlerOutcome::ack()
}

/// A shutdown that times out on a handler stops it, as the service's own shutdown does: once
/// `shutdown` returns, nothing of the app is left holding its state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timed_out_shutdown_stops_the_handler_it_waited_for() -> Result<(), Box<dyn Error>> {
    let state = Arc::new(());
    let held = Arc::clone(&state);
    let app = RustStream::new(AppInfo::new("stuck", "0.1.0"))
        .shutdown_timeout(Duration::from_millis(10))
        .on_startup(async move |()| Ok::<_, Infallible>(held))
        .with_broker(MemoryBroker::new(), |b| b.include(stuck));
    let tb = TestApp::start_live_within(app, Duration::from_millis(100)).await?;
    let unsettled = tb
        .broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("stuck")
        .publish()
        .await;
    assert!(unsettled.is_err(), "the handler outlives the deadline");

    tb.shutdown().await?;
    assert_eq!(
        Arc::strong_count(&state),
        1,
        "the handler the shutdown timed out on is still running",
    );
    Ok(())
}

/// Never finishes the delivery it is handed.
#[subscriber("stuck-a")]
async fn stuck_a(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    future::pending::<()>().await;
    HandlerOutcome::ack()
}

/// The same, on a second subscription.
#[subscriber("stuck-b")]
async fn stuck_b(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    future::pending::<()>().await;
    HandlerOutcome::ack()
}

/// The shutdown timeout bounds the whole teardown, however many subscriptions it waits for, as it
/// does for the service.
#[tokio::test(start_paused = true)]
async fn one_shutdown_timeout_bounds_every_stuck_subscription() -> Result<(), Box<dyn Error>> {
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
    let app = RustStream::new(AppInfo::new("stuck", "0.1.0"))
        .shutdown_timeout(SHUTDOWN_TIMEOUT)
        .with_broker(MemoryBroker::new(), |b| b.include(stuck_a).include(stuck_b));
    let tb = TestApp::start(app).await?;
    for name in ["stuck-a", "stuck-b"] {
        // The reaction never settles, so the publish is left once the handler holds the delivery.
        let publish = tb
            .broker::<MemoryBroker>()
            .message(&Job { id: 1 })
            .to(name)
            .publish();
        assert!(
            time::timeout(Duration::from_millis(1), publish)
                .await
                .is_err()
        );
    }

    let started = Instant::now();
    tb.shutdown().await?;
    assert_eq!(started.elapsed(), SHUTDOWN_TIMEOUT);
    Ok(())
}

/// Sends every delivery back at once.
#[subscriber("jobs")]
async fn refuse(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    HandlerOutcome::retry()
}

#[subscriber("jobs.dead")]
async fn bury(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    HandlerOutcome::ack()
}

// A requeue is a delivery still on its way: one publish settles only once the cap has been spent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capped_retry_is_settled_to_its_dead_letter() -> Result<(), Box<dyn Error>> {
    let app =
        RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(refuse)
                .max_attempts(nonzero!(5u32))
                .dead_letter("jobs.dead")
                .include(bury)
        });
    let tb = TestApp::start_live(app).await?;
    tb.broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("jobs")
        .publish()
        .await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(5);
    tb.broker::<MemoryBroker>()
        .subscriber("jobs.dead")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

/// A subscription of a broker that hands a requeued delivery back a little later, and drops it
/// once it has been delivered `limit` times.
#[derive(Clone, Copy)]
struct Limited {
    limit: u64,
}

/// How long the broker takes to hand a requeued delivery back.
const HAND_BACK: Duration = Duration::from_millis(50);

struct LimitedSubscriber {
    inner: MemorySubscriber,
    limit: u64,
}

struct LimitedMessage {
    inner: MemoryMessage,
    limit: u64,
}

impl IncomingMessage for LimitedMessage {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }

    fn redelivery_count(&self) -> Option<u64> {
        self.inner.redelivery_count()
    }
}

impl Settle for LimitedMessage {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.inner.ack()
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        if !requeue {
            return self.inner.nack(false).await;
        }
        if self.inner.redelivery_count() >= Some(self.limit) {
            return self.inner.ack().await;
        }
        let inner = self.inner;
        // The broker's own lag, on its own timer: nothing in the test waits on it.
        drop(tokio::spawn(async move {
            time::sleep(HAND_BACK).await;
            inner.nack(true).await
        }));
        Ok(())
    }
}

impl Subscriber for LimitedSubscriber {
    type Message = LimitedMessage;
    type Error = <MemorySubscriber as Subscriber>::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<LimitedMessage, Self::Error>> + Send + '_ {
        let limit = self.limit;
        self.inner
            .stream()
            .map(move |item| item.map(|inner| LimitedMessage { inner, limit }))
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Limited {
    type Subscriber = LimitedSubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "jobs"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<LimitedSubscriber, MemoryError> {
        Ok(LimitedSubscriber {
            inner: MemorySource::new("jobs").subscribe(connected).await?,
            limit: self.limit,
        })
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Limited {
    fn redelivery_address(
        &self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        let _ = connected;
        ready(Ok(RedeliveryAddress::new("jobs")))
    }
}

impl IntoSource for Limited {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

struct Refuse;

impl Handle<Job> for Refuse {
    fn handle(
        &self,
        _: &Job,
        (): &(),
        _: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
        ready(Err(HandlerOutcome::retry()))
    }
}

fn limited_app(limit: u64) -> RustStream {
    RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(
            subscription(Limited { limit }, Refuse)
                .undocumented()
                .build(),
        )
    })
}

// A requeue the broker is slow to hand back is waited for, not given up on at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requeue_handed_back_late_is_waited_for() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live(limited_app(4)).await?;
    tb.broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("jobs")
        .publish()
        .await?;
    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(4);
    tb.shutdown().await?;
    Ok(())
}

// A broker with a delivery limit of its own does not hand the last requeue back. The settle gives
// it up long before its deadline, without an error, and nothing later waits for it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requeue_the_broker_drops_is_given_up() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live(limited_app(3)).await?;
    let started = Instant::now();
    tb.broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("jobs")
        .publish()
        .await?;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the settle waited its whole deadline: {:?}",
        started.elapsed()
    );
    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(3);

    let again = Instant::now();
    tb.settle().await?;
    assert!(
        again.elapsed() < Duration::from_millis(500),
        "a requeue already given up was waited for again: {:?}",
        again.elapsed()
    );
    tb.shutdown().await?;
    Ok(())
}

// A broker that keeps handing the delivery back never lets the app settle. The deadline falls
// between two deliveries most of the time, which is no reason to take the last requeue as dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_without_a_limit_is_not_settled() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live_within(limited_app(u64::MAX), Duration::from_millis(1500)).await?;
    let published = tb
        .broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("jobs")
        .publish()
        .await;
    assert!(
        matches!(
            published,
            Err(PublishError::Publish {
                source: TestError::NotSettled { .. },
                ..
            })
        ),
        "{published:?}"
    );
    tb.shutdown().await?;
    Ok(())
}

/// A payload that is no [`Order`], published where orders go.
#[derive(Debug, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "orders")]
struct Garbled {
    nonsense: String,
}

fn garbled() -> Garbled {
    Garbled {
        nonsense: "x".to_owned(),
    }
}

/// An app whose one batch of `orders` closes only when `size` deliveries are in it, so what a test
/// publishes together is one batch.
fn batched_app(size: NonZeroUsize) -> RustStream {
    RustStream::new(AppInfo::new("batched", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(take_orders_lingering.batch(size))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_element_of_a_batch_is_settled_live() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live_within(batched_app(nonzero!(3)), Duration::from_secs(2)).await?;
    let broker = tb.broker::<MemoryBroker>();

    let (good, bad, other) = (Order { id: 1 }, garbled(), Order { id: 2 });
    let (first, second, third) = tokio::join!(
        broker.message(&good).publish(),
        broker.message(&bad).publish(),
        broker.message(&other).publish(),
    );
    first?;
    second?;
    third?;

    broker
        .subscriber("orders")
        .assert_called_once()
        .assert_batch_sizes(&[2]);
    assert_eq!(
        broker.subscriber("orders").received::<Order>(),
        [Order { id: 1 }, Order { id: 2 }]
    );
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_rejected_whole_is_settled_live() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live_within(batched_app(nonzero!(2)), Duration::from_secs(2)).await?;
    let broker = tb.broker::<MemoryBroker>();

    let (bad, other) = (garbled(), garbled());
    let (first, second) = tokio::join!(
        broker.message(&bad).publish(),
        broker.message(&other).publish(),
    );
    first?;
    second?;

    broker.subscriber("orders").assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

// Each publish is a batch of its own, and the worker reuses one buffer for all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_rejected_batch_in_a_row_is_settled_live() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start_live_within(batched_app(nonzero!(1)), Duration::from_secs(2)).await?;
    let broker = tb.broker::<MemoryBroker>();

    for _ in 0..3 {
        broker.message(&garbled()).publish().await?;
    }

    broker.subscriber("orders").assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

#[subscriber("orders.dead")]
async fn bury_garbled(garbled: &Garbled) -> HandlerOutcome {
    let _ = &garbled.nonsense;
    HandlerOutcome::ack()
}

// The rejected element is retried: the settle waits for each redelivery, up to the dead letter
// that the cap ends in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_rejected_element_is_waited_for_live() -> Result<(), Box<dyn Error>> {
    let app =
        RustStream::new(AppInfo::new("retried", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(
                take_orders_lingering
                    .batch(nonzero!(1))
                    .on_failure(FailurePolicies::default().with_decode(FailurePolicy::Retry)),
            )
            .max_attempts(nonzero!(3u32))
            .dead_letter("orders.dead")
            .include(bury_garbled)
        });
    let tb = TestApp::start_live_within(app, Duration::from_secs(2)).await?;
    let broker = tb.broker::<MemoryBroker>();

    broker.message(&garbled()).publish().await?;

    broker.subscriber("orders").assert_not_called();
    broker.subscriber("orders.dead").assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

/// An order whose decoding panics, as a codec or a custom `Deserialize` may.
#[derive(Debug, Deserialize)]
struct Touchy {
    #[serde(deserialize_with = "unlucky")]
    id: u64,
}

fn unlucky<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let id = u64::deserialize(deserializer)?;
    assert_ne!(id, 13, "unlucky order");
    Ok(id)
}

#[subscriber(Buffered::<OneAtATime<Name>>::new(OneAtATime(Name::new("orders")))
    .max_wait(Duration::from_secs(3600)))]
async fn take_touchy(orders: &[Touchy]) -> HandlerOutcome {
    let _ = orders.iter().map(|order| order.id).sum::<u64>();
    HandlerOutcome::ack()
}

// The panic comes after one element was refused and before any was settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_element_of_a_panicked_batch_is_settled_live() -> Result<(), Box<dyn Error>> {
    let app =
        RustStream::new(AppInfo::new("touchy", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(
                take_touchy
                    .batch(nonzero!(2))
                    .on_failure(FailurePolicies::default().with_panic(FailurePolicy::Drop)),
            )
        });
    let tb = TestApp::start_live_within(app, Duration::from_secs(2)).await?;
    let broker = tb.broker::<MemoryBroker>();

    let (bad, unlucky) = (garbled(), Order { id: 13 });
    let (first, second) = tokio::join!(
        broker.message(&bad).publish(),
        broker.message(&unlucky).publish(),
    );
    first?;
    second?;

    broker.subscriber("orders").assert_called_once();
    tb.shutdown().await?;
    Ok(())
}
