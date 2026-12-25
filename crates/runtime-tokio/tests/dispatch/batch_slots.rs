//! A batch subscription collects every batch into storage the runtime allocated once per worker:
//! a worker's slot and its taken batch trade places for each batch, so the broker is lent one of
//! the same two buffers for every fill, whatever the number of batches.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::future::ready;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryMessage, MemorySubscriber};
use ruststream::testing::{Outcome, TestApp};
use ruststream::{
    AddressedCopies, BatchStream, BatchSubscriber, RedeliveryAddress, RedeliveryAddressed,
    Seekable, Subscribe, Subscriber, SubscriptionSource,
};
use ruststream_runtime::RING;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tokio::time::timeout;

/// The message the batches carry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema, Outgoing)]
struct Job {
    id: u32,
}

/// How many different buffers the broker was lent to fill.
type Buffers = Arc<AtomicUsize>;

/// The capacity a lent buffer is marked with. A buffer keeps it through the runtime's exchanges,
/// and a new one comes with the batch size, far below. An address would not tell them apart: an
/// allocator hands a freed one back.
const MARK: usize = 64;

/// The in-memory subscription, which marks and counts every buffer it has not been lent before.
struct Probed {
    inner: MemorySubscriber<Retaining>,
    buffers: Buffers,
}

impl Subscriber for Probed {
    type Message = <MemorySubscriber<Retaining> as Subscriber>::Message;
    type Error = <MemorySubscriber<Retaining> as Subscriber>::Error;

    fn stream(
        &mut self,
    ) -> impl futures::Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        self.inner.stream()
    }
}

impl BatchSubscriber for Probed {
    type Batch = Vec<MemoryMessage<Retaining>>;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = Self::Error> + Send + '_ {
        Probing {
            inner: Box::pin(self.inner.batches(size)),
            buffers: Arc::clone(&self.buffers),
        }
    }
}

impl Seekable for Probed {
    type Seeker = <MemorySubscriber<Retaining> as Seekable>::Seeker;

    fn seeker(&self) -> Self::Seeker {
        self.inner.seeker()
    }
}

struct Probing<Inner> {
    inner: Pin<Box<Inner>>,
    buffers: Buffers,
}

impl<Inner> Unpin for Probing<Inner> {}

impl<Inner> BatchStream<Vec<MemoryMessage<Retaining>>> for Probing<Inner>
where
    Inner: BatchStream<Vec<MemoryMessage<Retaining>>>,
{
    type Error = Inner::Error;

    fn poll_fill(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slot: &mut Vec<MemoryMessage<Retaining>>,
    ) -> Poll<Option<Result<(), Self::Error>>> {
        // Marked before the fill, so a fill polled several times counts its buffer once.
        if slot.capacity() < MARK {
            slot.reserve(MARK - slot.len());
            self.buffers.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.as_mut().poll_fill(cx, slot)
    }
}

/// The descriptor that opens it.
#[derive(Clone)]
struct Probe {
    name: &'static str,
    buffers: Buffers,
}

impl SubscriptionSource<ConnectedMemoryBroker<Retaining>> for Probe {
    type Subscriber = Probed;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker<Retaining>,
    ) -> Result<Probed, MemoryError> {
        Ok(Probed {
            inner: Subscribe::subscribe(connected, self.name).await?,
            buffers: self.buffers,
        })
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker<Retaining>> for Probe {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker<Retaining>,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

#[subscriber(Probe { name: "sequential", buffers: Buffers::default() })]
async fn sequential(_jobs: &[Job]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(Probe { name: "pooled", buffers: Buffers::default() }, workers(2))]
async fn pooled(_jobs: &[Job]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(Probe { name: "threaded", buffers: Buffers::default() }, threads(2))]
async fn threaded(_jobs: &[Job], ctx: &mut Context<'_, (), Arc<Semaphore>>) -> HandlerOutcome {
    ctx.state().add_permits(1);
    HandlerOutcome::ack()
}

/// Six jobs in the log before the subscription opens, which the opening replay delivers in batches
/// of the size the mount asks for.
async fn replayed() -> MemoryBroker<Retaining> {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(32)));
    let publisher = broker.publisher();
    for id in 1..=6u32 {
        publisher
            .message(&Job { id })
            .to("sequential")
            .publish()
            .await
            .expect("publish");
        publisher
            .message(&Job { id })
            .to("pooled")
            .publish()
            .await
            .expect("publish");
    }
    broker
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequential_loop_fills_two_buffers_for_every_batch() {
    let buffers = Buffers::default();
    let app = RustStream::new(AppInfo::new("slots", "0.1.0")).with_broker(replayed().await, |b| {
        b.include(
            sequential
                .batch(nonzero!(1))
                .map_source(|probe| Probe {
                    buffers: Arc::clone(&buffers),
                    ..probe
                })
                .start_at(MemoryPosition::start()),
        )
    });
    let tb = TestApp::start(app).await.expect("startup failed");
    tb.settle().await.expect("the replayed batches settle");

    tb.broker::<MemoryBroker<Retaining>>()
        .subscriber("sequential")
        .assert_batch_sizes(&[1, 1, 1, 1, 1, 1])
        .settled(HandlerOutcome::ack());
    let lent = buffers.load(Ordering::Relaxed);
    assert!(lent <= 2, "six batches on one worker used {lent} buffers");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_fills_two_buffers_per_worker() {
    let buffers = Buffers::default();
    let app = RustStream::new(AppInfo::new("slots", "0.1.0")).with_broker(replayed().await, |b| {
        b.include(
            pooled
                .batch(nonzero!(1))
                .map_source(|probe| Probe {
                    buffers: Arc::clone(&buffers),
                    ..probe
                })
                .start_at(MemoryPosition::start()),
        )
    });
    let tb = TestApp::start(app).await.expect("startup failed");
    tb.settle().await.expect("the replayed batches settle");

    tb.broker::<MemoryBroker<Retaining>>()
        .subscriber("pooled")
        .assert_called(6)
        .settled(HandlerOutcome::ack());
    let lent = buffers.load(Ordering::Relaxed);
    assert!(
        lent <= 4,
        "six batches on a crew of two used {lent} buffers"
    );
}

/// Slots travel to a thread with their batch and come back with its settlement: the loop collects
/// far more batches than it ever allocates buffers for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn threads_settle_every_batch_and_return_its_slot() {
    const BATCHES: u32 = 64;
    // A full ring and a batch in hand for each of the two threads, the one being filled, and the
    // buffer each thread takes a batch into.
    const MOST: usize = 2 * (RING + 1) + 1 + 2;

    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(64)));
    let publisher = broker.publisher();
    for id in 1..=BATCHES {
        publisher
            .message(&Job { id })
            .to("threaded")
            .publish()
            .await
            .expect("publish");
    }
    let buffers = Buffers::default();
    let handled = Arc::new(Semaphore::new(0));
    let state = Arc::clone(&handled);
    let app = RustStream::new(AppInfo::new("slots", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(broker, |b| {
            b.include(
                threaded
                    .batch(nonzero!(1))
                    .map_source(|probe| Probe {
                        buffers: Arc::clone(&buffers),
                        ..probe
                    })
                    .start_at(MemoryPosition::start()),
            )
        });
    // The harness runs `threads(n)` on the test's runtime; the threads need the app itself.
    let running = app.start().await.expect("startup");
    timeout(Duration::from_secs(10), handled.acquire_many(BATCHES))
        .await
        .expect("every batch reaches a thread")
        .expect("the semaphore stays open")
        .forget();
    running.shutdown().await.expect("shutdown");

    let lent = buffers.load(Ordering::Relaxed);
    assert!(
        lent <= MOST,
        "{BATCHES} batches on two threads used {lent} buffers"
    );
}

/// Whether the handler already panicked: it panics once.
type Tripped = Arc<AtomicBool>;

/// Panics on its first batch, which `panic = drop` logs and skips, and acks every later one.
#[subscriber("panicky", on_failure(panic = drop))]
async fn panicky(_jobs: &[Job], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    assert!(
        ctx.state().swap(true, Ordering::Relaxed),
        "the first batch panics"
    );
    HandlerOutcome::ack()
}

/// A batch that panics leaves its worker's storage empty: the delivery that went back to the
/// subscription arrives alone in the next batch, with nothing of the first one beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_after_a_panicked_one_holds_only_its_own_deliveries() {
    let app = RustStream::new(AppInfo::new("slots", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Tripped::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(panicky.batch(nonzero!(4)))
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    timeout(Duration::from_secs(5), async {
        tb.message(&Job { id: 1 })
            .to("panicky")
            .publish()
            .await
            .expect("publish");
        tb.settle().await.expect("settle");
    })
    .await
    .expect("the batch after a panicked one settles");

    let broker = tb.broker::<MemoryBroker>();
    let subscriber = broker.subscriber("panicky");
    assert_eq!(subscriber.outcomes(), [Outcome::Panicked, Outcome::Ack]);
    assert_eq!(
        subscriber.batches::<Job>(),
        [vec![Job { id: 1 }], vec![Job { id: 1 }]]
    );
}
