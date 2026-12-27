//! A live settle tells a subscription's messages apart by their bodies. The broker here is the
//! in-memory one behind a subscription that holds a delivery back, repeats one, swallows one or
//! changes the body on the way, as a networked broker may.

use std::error::Error;
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryMessage, MemoryPublish,
    MemoryPublisher, MemorySource, MemorySubscriber,
};
use ruststream::nonzero;
use ruststream::runtime::{
    AppInfo, Context, ContextKind, Handle, HandlerOutcome, IntoSource, Outgoing as Copy,
    PublishExt, PublishTransform, RETRY_COUNT_HEADER, Reads, RustStream,
    subscriber as subscription,
};
use ruststream::testing::TestApp;
use ruststream::{
    AckError, AddressedCopies, HeaderMap, IncomingMessage, Outgoing, RedeliveryAddress,
    RedeliveryAddressed, Settle, Subscriber, SubscriptionSource,
};
use serde::{Deserialize, Serialize};
use tokio::time;
use tokio::time::Instant;

#[derive(Debug, Outgoing, Serialize, Deserialize)]
struct Task {
    id: u64,
}

/// The body `Task { id }` is published with.
fn body(id: u64) -> Vec<u8> {
    format!("{{\"id\":{id}}}").into_bytes()
}

/// What the broker does to the deliveries of `jobs`.
#[derive(Clone)]
struct Tampered {
    broker: MemoryBroker,
    /// The task whose first delivery comes this much later, the ones behind it going ahead.
    hold: Option<(u64, Duration)>,
    /// The task delivered twice.
    repeat: Option<u64>,
    /// The task that never arrives.
    swallow: Option<u64>,
    /// Whether a body arrives with a trailing space: other bytes, the same value.
    reword: bool,
    /// Whether a requeue is taken and nothing comes of it, as at a delivery limit of the broker.
    drop_requeues: bool,
}

impl Tampered {
    fn new(broker: &MemoryBroker) -> Self {
        Self {
            broker: broker.clone(),
            hold: None,
            repeat: None,
            swallow: None,
            reword: false,
            drop_requeues: false,
        }
    }
}

struct TamperedSubscriber {
    inner: MemorySubscriber,
    rules: Tampered,
    held: AtomicBool,
    repeated: AtomicBool,
}

struct TamperedMessage {
    inner: MemoryMessage,
    reworded: Option<Vec<u8>>,
    dropped: bool,
}

impl IncomingMessage for TamperedMessage {
    fn payload(&self) -> &[u8] {
        self.reworded
            .as_deref()
            .unwrap_or_else(|| self.inner.payload())
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }
}

impl Settle for TamperedMessage {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.inner.ack()
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.inner.nack(requeue && !self.dropped)
    }

    fn supports_nack_after(&self) -> bool {
        self.inner.supports_nack_after()
    }

    fn nack_after(self, delay: Duration) -> impl Future<Output = Result<(), AckError>> {
        self.inner.nack_after(delay)
    }
}

impl Subscriber for TamperedSubscriber {
    type Message = TamperedMessage;
    type Error = <MemorySubscriber as Subscriber>::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<TamperedMessage, Self::Error>> + Send + '_ {
        let Self {
            inner,
            rules,
            held,
            repeated,
        } = self;
        let (rules, held, repeated) = (&*rules, &*held, &*repeated);
        inner.stream().filter_map(async move |item| {
            let Ok(inner) = item;
            let is = |id: u64| inner.payload() == body(id).as_slice();
            if rules.swallow.is_some_and(is) {
                inner.ack().await.expect("the broker takes the ack");
                return None;
            }
            if let Some((id, delay)) = rules.hold
                && is(id)
                && !held.swap(true, Ordering::SeqCst)
            {
                // The broker's own lag, on its own timer: nothing in the test waits on it.
                drop(tokio::spawn(async move {
                    time::sleep(delay).await;
                    inner.nack(true).await
                }));
                return None;
            }
            if let Some(id) = rules.repeat
                && is(id)
                && !repeated.swap(true, Ordering::SeqCst)
            {
                rules
                    .broker
                    .publisher()
                    .message(&Task { id })
                    .to("jobs")
                    .publish()
                    .await
                    .expect("the broker takes the copy");
            }
            // As an envelope does it: the publish is wrapped, and what is sent already wrapped, a
            // retry copy, arrives as it was sent.
            let reworded = (rules.reword && !inner.payload().ends_with(b" "))
                .then(|| [inner.payload(), b" "].concat());
            Some(Ok(TamperedMessage {
                inner,
                reworded,
                dropped: rules.drop_requeues,
            }))
        })
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Tampered {
    type Subscriber = TamperedSubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "jobs"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<TamperedSubscriber, MemoryError> {
        Ok(TamperedSubscriber {
            inner: MemorySource::new("jobs").subscribe(connected).await?,
            rules: self,
            held: AtomicBool::new(false),
            repeated: AtomicBool::new(false),
        })
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Tampered {
    fn redelivery_address(
        &self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        let _ = connected;
        ready(Ok(RedeliveryAddress::new("jobs")))
    }
}

impl IntoSource for Tampered {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

/// Retries the first `times` deliveries of the task named, after the delay where one is set, and
/// acknowledges everything else.
struct RetryOnce {
    task: Option<u64>,
    after: Option<Duration>,
    times: usize,
    retried: Arc<AtomicUsize>,
}

impl RetryOnce {
    fn of(task: Option<u64>) -> Self {
        Self {
            task,
            after: None,
            times: 1,
            retried: Arc::default(),
        }
    }
}

impl Handle<Task> for RetryOnce {
    fn handle(
        &self,
        task: &Task,
        (): &(),
        _: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
        let retry =
            self.task == Some(task.id) && self.retried.fetch_add(1, Ordering::SeqCst) < self.times;
        ready(if retry {
            Err(self
                .after
                .map_or_else(HandlerOutcome::retry, HandlerOutcome::retry_after))
        } else {
            Ok(())
        })
    }
}

fn app(broker: MemoryBroker, rules: Tampered, handler: RetryOnce) -> RustStream {
    RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| {
        b.include(subscription(rules, handler).undocumented().build())
    })
}

async fn publish(tb: &TestApp<()>, id: u64) -> Result<(), Box<dyn Error>> {
    tb.broker::<MemoryBroker>()
        .message(&Task { id })
        .to("jobs")
        .publish()
        .await?;
    Ok(())
}

// The first task comes back from its retry long before the second one arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requeue_that_came_back_does_not_stand_for_a_publish() -> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.hold = Some((2, Duration::from_secs(3)));
    let tb = TestApp::start_live(app(broker, rules, RetryOnce::of(Some(1)))).await?;

    publish(&tb, 1).await?;
    publish(&tb, 2).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(3);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_does_not_stand_for_a_publish() -> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.repeat = Some(1);
    rules.hold = Some((2, Duration::from_secs(2)));
    let tb = TestApp::start_live(app(broker, rules, RetryOnce::of(None))).await?;

    publish(&tb, 1).await?;
    publish(&tb, 2).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(3);
    tb.shutdown().await?;
    Ok(())
}

// What the service sent from a startup hook is not the message the test waits for. The clock is
// paused once the app is up, so a stall of the machine cannot pass for the broker's lag.
#[tokio::test]
async fn a_delivery_the_test_did_not_publish_does_not_end_its_publish_at_once()
-> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.hold = Some((1, Duration::from_millis(200)));
    let app = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| {
        b.after_startup(MemoryPublish, async move |publisher: MemoryPublisher| {
            publisher
                .message(&Task { id: 0 })
                .to("jobs")
                .publish()
                .await
        })
        .include(
            subscription(rules, RetryOnce::of(None))
                .undocumented()
                .build(),
        )
    });
    let tb = TestApp::start_live(app).await?;
    time::pause();

    publish(&tb, 1).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

// The clock is paused once the app is up: it moves only for a wait, so a slow machine adds nothing.
#[tokio::test]
async fn a_changed_body_is_taken_for_its_publish_after_the_quiet() -> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.reword = true;
    let tb = TestApp::start_live_within(
        app(broker, rules, RetryOnce::of(None)),
        Duration::from_secs(30),
    )
    .await?;
    time::pause();

    let started = Instant::now();
    publish(&tb, 1).await?;
    let first = started.elapsed();
    assert!(
        first >= Duration::from_millis(900) && first < Duration::from_secs(10),
        "the changed body is taken after a quiet second: {first:?}",
    );

    let started = Instant::now();
    tb.settle().await?;
    let second = started.elapsed();
    assert!(
        second < Duration::from_millis(900),
        "the publish already taken is waited for again: {second:?}",
    );
    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}

// The redelivery has the changed body too: it must not leave the publish with nothing that can
// stand for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_body_that_was_retried_still_settles() -> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.reword = true;
    let tb = TestApp::start_live_within(
        app(broker, rules, RetryOnce::of(Some(1))),
        Duration::from_secs(5),
    )
    .await?;

    publish(&tb, 1).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_that_never_arrives_is_named() -> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.swallow = Some(2);
    let tb = TestApp::start_live_within(
        app(broker, rules, RetryOnce::of(Some(1))),
        Duration::from_secs(4),
    )
    .await?;

    publish(&tb, 1).await?;
    let lost = tb
        .broker::<MemoryBroker>()
        .message(&Task { id: 2 })
        .to("jobs")
        .publish()
        .await;

    let lost = lost.expect_err("the second task never arrives").to_string();
    assert!(lost.contains("subscription \"jobs\""), "{lost}");
    // The first task came twice, its retry included, and one message is still expected.
    assert!(lost.contains("2 of 3"), "{lost}");
    tb.shutdown().await?;
    Ok(())
}

// The broker holds the delay itself, and delivers the changed body again when it is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_body_retried_by_the_broker_after_a_delay_still_settles()
-> Result<(), Box<dyn Error>> {
    let delay = Duration::from_secs(3);
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.reword = true;
    let mut handler = RetryOnce::of(Some(1));
    handler.after = Some(delay);
    let tb =
        TestApp::start_live_within(app(broker, rules, handler), Duration::from_secs(10)).await?;

    publish(&tb, 1).await?;
    tb.advance(delay).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

// Two equal messages, changed, both retried, and the broker drops both: nothing is left to wait
// for after a quiet second.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn equal_changed_bodies_whose_requeues_are_dropped_still_settle() -> Result<(), Box<dyn Error>>
{
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.reword = true;
    rules.drop_requeues = true;
    let mut handler = RetryOnce::of(Some(1));
    handler.times = 2;
    let tb =
        TestApp::start_live_within(app(broker, rules, handler), Duration::from_secs(5)).await?;

    publish(&tb, 1).await?;
    publish(&tb, 1).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

// Under a cap the runtime publishes the retry itself, and the broker changes that copy the way it
// changed the publish.
fn capped(broker: MemoryBroker, handler: RetryOnce) -> RustStream {
    let mut rules = Tampered::new(&broker);
    rules.reword = true;
    RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| {
        b.include(subscription(rules, handler).undocumented().build())
            .max_attempts(nonzero!(3u32))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_body_whose_retry_is_a_copy_still_settles() -> Result<(), Box<dyn Error>> {
    let app = capped(MemoryBroker::new(), RetryOnce::of(Some(1)));
    let tb = TestApp::start_live_within(app, Duration::from_secs(5)).await?;

    publish(&tb, 1).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

// The first delivery is taken for the publish before the copy exists, and stays so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_body_whose_retry_is_a_delayed_copy_still_settles() -> Result<(), Box<dyn Error>>
{
    let delay = Duration::from_secs(3);
    let mut handler = RetryOnce::of(Some(1));
    handler.after = Some(delay);
    let app = capped(MemoryBroker::new(), handler);
    let tb = TestApp::start_live_within(app, Duration::from_secs(10)).await?;

    publish(&tb, 1).await?;
    tb.advance(delay).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

/// Takes the retry count off a copy, as a destination that carries no headers does.
#[derive(Clone)]
struct Uncounted;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Uncounted {
    type Destination = Reads;

    fn apply(&self, out: &mut Copy<'_>, _: &mut Option<Options>, _: &K::View<'_>) {
        out.headers_mut().remove(RETRY_COUNT_HEADER);
    }
}

// Nothing in the copy's message says it is one: the runtime knows, not the headers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_carries_no_count_is_still_a_copy() -> Result<(), Box<dyn Error>> {
    let broker = MemoryBroker::new();
    let mut rules = Tampered::new(&broker);
    rules.reword = true;
    let app = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(broker, |b| {
        b.include(
            subscription(rules, RetryOnce::of(Some(1)))
                .undocumented()
                .build(),
        )
        .max_attempts(nonzero!(3u32))
        .out_retry(MemoryPublish)
        .transform(Uncounted)
    });
    let tb = TestApp::start_live_within(app, Duration::from_secs(5)).await?;

    publish(&tb, 1).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    tb.shutdown().await?;
    Ok(())
}

// The copy that carries a spent delivery away is a publish to its own subscription, and pairs
// with its delivery there at once. The paused clock moves only for a wait.
#[tokio::test]
async fn a_dead_letter_copy_settles_without_a_quiet_second() -> Result<(), Box<dyn Error>> {
    let app =
        RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(
                subscription("jobs", RetryOnce::of(Some(1)))
                    .undocumented()
                    .build(),
            )
            .max_attempts(nonzero!(1u32))
            .dead_letter("jobs.dead")
            .include(
                subscription("jobs.dead", RetryOnce::of(None))
                    .undocumented()
                    .build(),
            )
        });
    let tb = TestApp::start_live(app).await?;
    time::pause();

    let started = Instant::now();
    publish(&tb, 1).await?;
    let took = started.elapsed();

    assert!(took < Duration::from_millis(900), "{took:?}");
    tb.broker::<MemoryBroker>()
        .subscriber("jobs.dead")
        .assert_called_once();
    tb.shutdown().await?;
    Ok(())
}
