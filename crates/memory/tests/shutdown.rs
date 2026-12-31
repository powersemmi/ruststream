//! A subscription of `MemoryBroker` ends when its bus is shut down.

#![cfg(feature = "std")]
// The checks are generic functions the tests call, which clippy does not count as test code.
// A harness future is not `Send`.
#![allow(clippy::unwrap_used, clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{FutureExt, Stream, StreamExt};
use ruststream::memory::{
    LogMode, MemoryBroker, MemoryError, MemoryMessage, MemoryPattern, MemoryPosition, Retaining,
    Retention,
};
use ruststream::runtime::{
    AppInfo, HandlerOutcome, HealthState, RustStream, RustStreamError, State, SubscriptionEnd,
};
use ruststream::testing::TestApp;
use ruststream::{
    AckError, BatchStream, BatchSubscriber, Broker, BytesMut, ConnectedBroker, Deserialized,
    FromFramework, FromRef, IncomingMessage, Outgoing, OutgoingMessage, Publisher, Seekable,
    Seeker, Settle, Subscribe, Subscriber, SubscriptionSource, nonzero, subscriber,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::{task, time};

const DELAY: Duration = Duration::from_secs(5);
const DEADLINE: Duration = Duration::from_secs(60);

fn retaining() -> MemoryBroker<Retaining> {
    MemoryBroker::retaining(Retention::Messages(nonzero!(64)))
}

async fn publish(publisher: &impl Publisher<Payload = ruststream::Take>, name: &str, body: &[u8]) {
    let message = OutgoingMessage::with_payload(name, BytesMut::from(body));
    let sent = publisher.send(message, None, FromFramework::__VALUE).await;
    assert!(sent.is_ok(), "publish on a live bus");
}

async fn shut_down<Log: LogMode>(bus: &MemoryBroker<Log>) {
    let connected = bus.clone().connect().await.expect("memory connect");
    connected.shutdown().await.expect("memory shutdown");
}

/// The next item of the stream, failing the test rather than waiting forever.
async fn next<S: Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
    time::timeout(DEADLINE, stream.next())
        .await
        .expect("the subscription neither yields nor ends")
}

/// The next batch, or `None` where the subscription ended.
async fn filled<M>(
    stream: &mut Pin<&mut impl BatchStream<Vec<M>, Error = Infallible>>,
) -> Option<Vec<M>> {
    let mut slot = Vec::new();
    let step = time::timeout(
        DEADLINE,
        poll_fn(|cx| stream.as_mut().poll_fill(cx, &mut slot)),
    )
    .await
    .expect("the subscription neither yields nor ends");
    step.map(|_| slot)
}

fn assert_refused(settled: Result<(), AckError>) {
    let Err(AckError::Broker(refused)) = settled else {
        panic!("a retry after the shutdown must be refused, got {settled:?}");
    };
    assert!(
        matches!(refused.downcast_ref(), Some(MemoryError::ShutDown)),
        "got {refused}"
    );
}

macro_rules! on_both_logs {
    ($check:ident) => {
        $check(MemoryBroker::new()).await;
        $check(retaining()).await;
    };
}

async fn an_idle_reader_ends<Log: LogMode>(bus: MemoryBroker<Log>) {
    let connected = bus.clone().connect().await.unwrap();
    let mut named = bus.subscribe("idle");
    let mut batched = bus.subscribe("idle");
    let mut pattern = MemoryPattern::new("idle.*")
        .subscribe(&connected)
        .await
        .unwrap();

    let reader = tokio::spawn(async move {
        let mut stream = pin!(named.stream());
        assert!(
            stream.next().await.is_none(),
            "the stream of a shut-down bus ends"
        );
    });
    let batch_reader = tokio::spawn(async move {
        let mut stream = pin!(batched.batches(nonzero!(8)));
        let mut slot = Vec::new();
        let step = poll_fn(|cx| stream.as_mut().poll_fill(cx, &mut slot)).await;
        assert!(step.is_none(), "the batch stream of a shut-down bus ends");
    });
    let pattern_reader = tokio::spawn(async move {
        let mut stream = pin!(pattern.stream());
        assert!(
            stream.next().await.is_none(),
            "the pattern stream of a shut-down bus ends"
        );
    });
    // Each reader parks on its empty queue before the bus goes.
    task::yield_now().await;

    shut_down(&bus).await;
    for reader in [reader, batch_reader, pattern_reader] {
        time::timeout(DEADLINE, reader)
            .await
            .expect("an idle subscription outlives its bus")
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_subscription_ends_when_the_bus_shuts_down() {
    on_both_logs!(an_idle_reader_ends);
}

async fn queued_first_then_the_end<Log: LogMode>(bus: MemoryBroker<Log>) {
    let mut single = bus.subscribe("queued");
    let mut batched = bus.subscribe("queued");
    let publisher = bus.publisher();
    publish(&publisher, "queued", b"a").await;
    publish(&publisher, "queued", b"b").await;
    shut_down(&bus).await;

    let mut stream = pin!(single.stream());
    for expected in [b"a", b"b"] {
        let message = next(&mut stream).await.unwrap().unwrap();
        assert_eq!(message.payload(), expected, "what was queued comes first");
        message.ack().await.unwrap();
    }
    assert!(
        next(&mut stream).await.is_none(),
        "the queue is empty, so the stream ends"
    );
    assert!(next(&mut stream).await.is_none(), "the end stays the end");

    let mut groups = pin!(batched.batches(nonzero!(8)));
    let batch: Vec<MemoryMessage<Log>> = filled(&mut groups).await.unwrap();
    assert_eq!(batch.len(), 2, "the batch holds what was queued");
    for message in batch {
        message.ack().await.unwrap();
    }
    assert!(
        filled(&mut groups).await.is_none(),
        "the queue is empty, so the stream ends"
    );
    assert!(filled(&mut groups).await.is_none(), "the end stays the end");
}

#[tokio::test(start_paused = true)]
async fn what_was_queued_is_handed_out_before_the_end() {
    on_both_logs!(queued_first_then_the_end);
}

async fn retries_are_refused<Log: LogMode>(bus: MemoryBroker<Log>) {
    let mut single = bus.subscribe("retried");
    let mut batched = bus.subscribe("retried");
    let publisher = bus.publisher();
    for body in [b"a", b"b", b"c", b"d"] {
        publish(&publisher, "retried", body).await;
    }

    let mut stream = pin!(single.stream());
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(next(&mut stream).await.unwrap().unwrap());
    }
    let mut groups = pin!(batched.batches(nonzero!(8)));
    let batch: Vec<MemoryMessage<Log>> = filled(&mut groups).await.unwrap();
    assert_eq!(batch.len(), 4, "every delivery is held");
    shut_down(&bus).await;

    for mut messages in [held, batch] {
        let dropped = messages.pop().unwrap();
        let later = messages.pop().unwrap();
        let zero = messages.pop().unwrap();
        let now = messages.pop().unwrap();
        assert_refused(now.nack(true).await);
        assert_refused(zero.nack_after(Duration::ZERO).await);
        assert_refused(later.nack_after(DELAY).await);
        drop(dropped);
    }
    time::advance(DELAY * 2).await;
    task::yield_now().await;
    assert!(next(&mut stream).await.is_none(), "a retry came back");
    assert!(filled(&mut groups).await.is_none(), "a retry came back");
}

#[tokio::test(start_paused = true)]
async fn a_retry_after_the_shutdown_is_refused_and_does_not_come_back() {
    on_both_logs!(retries_are_refused);
}

async fn a_pending_delayed_retry_is_dropped<Log: LogMode>(bus: MemoryBroker<Log>) {
    let mut subscriber = bus.subscribe("delayed");
    publish(&bus.publisher(), "delayed", b"a").await;
    let mut stream = pin!(subscriber.stream());
    let message = next(&mut stream).await.unwrap().unwrap();
    message.nack_after(DELAY).await.unwrap();
    shut_down(&bus).await;

    assert!(
        matches!(stream.next().now_or_never(), Some(None)),
        "the subscription waits for a redelivery the shut-down bus will not make"
    );
    time::advance(DELAY * 2).await;
    task::yield_now().await;
    assert!(
        next(&mut stream).await.is_none(),
        "a delayed retry came back"
    );
}

#[tokio::test(start_paused = true)]
async fn a_delayed_retry_pending_at_the_shutdown_is_dropped() {
    on_both_logs!(a_pending_delayed_retry_is_dropped);
}

async fn a_new_connect_revives_nothing_old<Log: LogMode>(bus: MemoryBroker<Log>) {
    let mut old = bus.subscribe("revived");
    publish(&bus.publisher(), "revived", b"a").await;
    let mut old_stream = pin!(old.stream());
    let held = next(&mut old_stream).await.unwrap().unwrap();
    shut_down(&bus).await;

    let connected = bus.clone().connect().await.unwrap();
    let mut new = connected.subscribe("revived").await.unwrap();
    publish(&connected.publisher(), "revived", b"b").await;

    assert_refused(held.nack(true).await);
    assert!(
        next(&mut old_stream).await.is_none(),
        "the old subscription is not revived"
    );
    let mut new_stream = pin!(new.stream());
    let message = next(&mut new_stream).await.unwrap().unwrap();
    assert_eq!(
        message.payload(),
        b"b",
        "the new subscription reads the new bus"
    );
    message.ack().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_new_connect_does_not_revive_an_old_subscription() {
    on_both_logs!(a_new_connect_revives_nothing_old);
}

#[tokio::test(start_paused = true)]
async fn a_seek_on_a_subscription_of_a_former_life_is_refused() {
    let bus = retaining();
    let subscriber = bus.subscribe("sought");
    let seeker = subscriber.seeker();
    shut_down(&bus).await;
    let _connected = bus.clone().connect().await.unwrap();

    assert!(matches!(
        seeker.seek(MemoryPosition::start()).await,
        Err(MemoryError::ShutDown)
    ));
}

async fn a_retry_nobody_reads_is_accepted<Log: LogMode>(bus: MemoryBroker<Log>) {
    let mut left = bus.subscribe("left");
    let publisher = bus.publisher();
    publish(&publisher, "left", b"a").await;
    publish(&publisher, "left", b"b").await;
    let (now, later) = {
        let mut stream = pin!(left.stream());
        let now = next(&mut stream).await.unwrap().unwrap();
        let later = next(&mut stream).await.unwrap().unwrap();
        (now, later)
    };
    drop(left);
    let mut other = bus.subscribe("left");
    // Publishes since the subscriber left must not turn "nobody reads it" into "shut down".
    publish(&publisher, "left", b"since").await;

    now.nack(true).await.unwrap();
    later.nack_after(DELAY).await.unwrap();
    time::advance(DELAY * 2).await;
    task::yield_now().await;

    let mut stream = pin!(other.stream());
    let message = next(&mut stream).await.unwrap().unwrap();
    assert_eq!(message.payload(), b"since", "only what was published since");
    message.ack().await.unwrap();
    assert!(
        stream.next().now_or_never().is_none(),
        "a retry reached another subscription"
    );
}

#[tokio::test(start_paused = true)]
async fn a_retry_whose_subscriber_left_lands_nowhere() {
    on_both_logs!(a_retry_nobody_reads_is_accepted);
}

async fn a_late_subscribe_ends_at_once<Log: LogMode>(bus: MemoryBroker<Log>) {
    shut_down(&bus).await;
    let mut subscriber = bus.subscribe("late");
    let mut stream = pin!(subscriber.stream());
    assert!(
        matches!(stream.next().now_or_never(), Some(None)),
        "a late subscriber receives nothing"
    );
}

#[tokio::test]
async fn a_subscribe_on_a_shut_down_broker_ends_at_once() {
    on_both_logs!(a_late_subscribe_ends_at_once);
}

/// What a handler and its test tell each other.
#[derive(Default)]
struct Gate {
    calls: AtomicUsize,
    entered: Notify,
    resume: Notify,
}

#[derive(Clone, Default, FromRef)]
struct Gates {
    gate: Arc<Gate>,
}

#[derive(Clone, Default, FromRef)]
struct Seen {
    calls: Arc<AtomicUsize>,
}

#[derive(Serialize, Deserialize, Outgoing)]
struct Job {
    id: u32,
}

/// A body the handler does not decode.
#[derive(Deserialized)]
struct Frame<'a>(#[allow(dead_code)] &'a [u8]);

/// Waits for the test to shut the bus down, then asks for the delivery again.
#[subscriber("harness.retry")]
async fn retries(_job: &Job, State(gate): State<Arc<Gate>>) -> HandlerOutcome {
    // A redelivery, which the test counts as a second call, does not wait for it.
    if gate.calls.fetch_add(1, Ordering::Relaxed) > 0 {
        return HandlerOutcome::ack();
    }
    gate.entered.notify_one();
    gate.resume.notified().await;
    HandlerOutcome::retry()
}

#[subscriber("harness.later")]
async fn retries_later(_job: &Job, State(gate): State<Arc<Gate>>) -> HandlerOutcome {
    // A redelivery, which the test counts as a second call, does not wait for it.
    if gate.calls.fetch_add(1, Ordering::Relaxed) > 0 {
        return HandlerOutcome::ack();
    }
    gate.entered.notify_one();
    gate.resume.notified().await;
    HandlerOutcome::retry_after(DELAY)
}

async fn a_retry_under_the_harness_does_not_come_back<Log: LogMode>(
    bus: MemoryBroker<Log>,
    subject: &str,
    outcome: HandlerOutcome,
) -> Result<(), Box<dyn Error>> {
    let gates = Gates::default();
    let state = gates.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(bus.clone(), |b| {
            b.include(retries)
                .max_attempts(nonzero!(2u32))
                .include(retries_later)
        });
    let tb = TestApp::start(app).await?;
    let broker = tb.broker::<MemoryBroker<Log>>();
    let (published, ()) = tokio::join!(
        broker.message(&Job { id: 1 }).to(subject).publish(),
        async {
            gates.gate.entered.notified().await;
            shut_down(&bus).await;
            gates.gate.resume.notify_one();
        }
    );
    published?;
    tb.advance(DELAY * 2).await?;

    broker
        .subscriber(subject)
        .assert_called_once()
        .settled(outcome);
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_retry_after_the_shutdown_does_not_come_back_under_the_harness()
-> Result<(), Box<dyn Error>> {
    let (retry, later) = (HandlerOutcome::retry, HandlerOutcome::retry_after(DELAY));
    a_retry_under_the_harness_does_not_come_back(MemoryBroker::new(), "harness.retry", retry())
        .await?;
    a_retry_under_the_harness_does_not_come_back(retaining(), "harness.retry", retry()).await?;
    a_retry_under_the_harness_does_not_come_back(MemoryBroker::new(), "harness.later", later)
        .await?;
    Ok(())
}

#[subscriber("harness.counted")]
async fn counted(_body: &Frame<'_>, State(calls): State<Arc<AtomicUsize>>) -> HandlerOutcome {
    calls.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_subscription_ends_under_the_harness() -> Result<(), Box<dyn Error>> {
    let bus = MemoryBroker::new();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async |()| Ok::<_, Infallible>(Seen::default()))
        .on_subscription_end(SubscriptionEnd::FailFast)
        .with_broker(bus.clone(), |b| b.include(counted));
    let tb = TestApp::start(app).await?;
    let running = Handle::current().metrics().num_alive_tasks();
    shut_down(&bus).await;
    // An end read during a stop is not reported. The harness has no health probe, so wait for
    // the loop's task to finish: it reports the end before it returns.
    let runtime = Handle::current();
    time::timeout(Duration::from_secs(5), async {
        while runtime.metrics().num_alive_tasks() >= running {
            task::yield_now().await;
        }
    })
    .await
    .expect("the dispatch loop never read the end of its subscription");

    let Err(RustStreamError::Dispatch(reason)) = tb.shutdown().await else {
        panic!("the ended subscription must fail the service");
    };
    assert!(reason.contains("harness.counted"), "got: {reason}");
    Ok(())
}

/// Holds its delivery until the test lets it go, and counts it once it has.
#[subscriber("harness.slow")]
async fn slow(_body: &Frame<'_>, State(gate): State<Arc<Gate>>) -> HandlerOutcome {
    gate.entered.notify_one();
    gate.resume.notified().await;
    gate.calls.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn a_graceful_stop_under_the_harness_still_drains() -> Result<(), Box<dyn Error>> {
    let bus = MemoryBroker::new();
    let gates = Gates::default();
    let state = gates.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .on_subscription_end(SubscriptionEnd::FailFast)
        .with_broker(bus.clone(), |b| b.include(slow));
    let tb = TestApp::start(app).await?;
    let publisher = bus.publisher();
    for _ in 0..3 {
        publish(&publisher, "harness.slow", b"a").await;
    }
    gates.gate.entered.notified().await;

    // The delivery in flight is finished, what was still queued leaves with the subscription.
    let (stopped, ()) = tokio::join!(tb.shutdown(), async { gates.gate.resume.notify_one() });
    stopped?;
    assert_eq!(gates.gate.calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[subscriber("shared.work")]
async fn on_shared(_body: &Frame<'_>) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("own.work")]
async fn on_own(_body: &Frame<'_>) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[tokio::test]
async fn stopping_one_service_fails_the_other_under_fail_fast() -> Result<(), Box<dyn Error>> {
    let bus = MemoryBroker::new();
    let first = RustStream::new(AppInfo::new("first", "0.1.0"))
        .with_broker(bus.clone(), |b| b.include(on_own));
    let second = RustStream::new(AppInfo::new("second", "0.1.0"))
        .on_subscription_end(SubscriptionEnd::FailFast)
        .with_broker(bus, |b| b.include(on_shared));
    let first = first.start().await?;
    let second = second.start().await?;
    let mut health = second.health();

    first.shutdown().await?;
    time::timeout(Duration::from_secs(5), async {
        while !matches!(health.state(), HealthState::Failed { .. }) {
            health.changed().await;
        }
    })
    .await
    .expect("the second service never noticed its subscription ending");

    let Err(RustStreamError::Dispatch(reason)) = second.shutdown().await else {
        panic!("the stream end must surface as the service's failure");
    };
    assert!(reason.contains("shared.work"), "got: {reason}");
    Ok(())
}

#[tokio::test]
async fn stopping_one_service_leaves_the_other_running_by_default() -> Result<(), Box<dyn Error>> {
    let bus = MemoryBroker::new();
    let first = RustStream::new(AppInfo::new("first", "0.1.0"))
        .with_broker(bus.clone(), |b| b.include(on_own));
    let second = RustStream::new(AppInfo::new("second", "0.1.0"))
        .with_broker(bus, |b| b.include(on_shared))
        .with_broker(MemoryBroker::new(), |b| b.include(on_own));
    let first = first.start().await?;
    let second = second.start().await?;
    let mut health = second.health();
    assert_eq!(health.subscriptions().active, 2);

    first.shutdown().await?;
    time::timeout(Duration::from_secs(5), async {
        while health.subscriptions().active != 1 {
            health.changed().await;
        }
    })
    .await
    .expect("the probe never counted the ended subscription out");
    assert_eq!(health.state(), HealthState::Running);

    second.shutdown().await?;
    Ok(())
}

#[subscriber("alone.retry")]
async fn forever(_body: &Frame<'_>, State(calls): State<Arc<AtomicUsize>>) -> HandlerOutcome {
    calls.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry()
}

#[subscriber("alone.later")]
async fn much_later(_body: &Frame<'_>, State(calls): State<Arc<AtomicUsize>>) -> HandlerOutcome {
    calls.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry_after(Duration::from_secs(3600))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_alone_on_its_bus_reports_no_end_when_it_stops() -> Result<(), Box<dyn Error>> {
    let bus = MemoryBroker::new();
    let seen = Seen::default();
    let state = seen.clone();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .on_subscription_end(SubscriptionEnd::FailFast)
        .with_broker(bus.clone(), |b| b.include(forever))
        .with_broker(bus.clone(), |b| b.include(much_later));
    let running = app.start().await?;
    let health = running.health();
    let publisher = bus.publisher();
    publish(&publisher, "alone.retry", b"a").await;
    publish(&publisher, "alone.later", b"b").await;
    // Both retries are under way: the immediate one has looped, the delayed one is waiting.
    time::timeout(Duration::from_secs(5), async {
        while seen.calls.load(Ordering::Relaxed) < 3 {
            task::yield_now().await;
        }
    })
    .await
    .expect("the handlers never ran");

    running.shutdown().await?;
    assert_eq!(health.state(), HealthState::Stopped);
    Ok(())
}
