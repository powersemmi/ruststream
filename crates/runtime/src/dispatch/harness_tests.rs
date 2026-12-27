//! What the dispatch copies of a batch for the test harness: nothing while no harness watches,
//! and one clone of each value a batch lends while one does.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context as TaskContext, Poll};
use std::sync::Mutex;

use futures::{Stream, stream};
use ruststream_core::__alloc::bytes::BytesMut;
use ruststream_core::Places;
use tokio_util::task::TaskTracker;

use super::{Delivery, DispatchFailure, run_batch};
use crate::batch::{BatchHandler, CarriedBatch};
use crate::codec::CodecError;
use crate::context::Context;
use crate::failure::{FailurePolicies, FailurePolicy};
use crate::handler::HandlerOutcome;
use crate::testing::coordinator::Coordinator;
use crate::testkit::Shutdown;
use crate::testkit::Tracked;
use crate::{
    AckError, BatchSlot, BatchStream, BatchSubscriber, CarriesBatch, HeaderSet, IncomingMessage,
    NamedCopies, Settle, Subscriber, SubscriptionSource,
};
use ruststream::memory::{ConnectedMemoryBroker, MemoryError};

/// A value that counts the clones made of it.
#[derive(Debug)]
struct Counted(Arc<AtomicUsize>);

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(&self.0))
    }
}

/// What the deliveries of a page had done to them, in order.
type Settled = Arc<Mutex<Vec<String>>>;

/// What a delivery's broker says of it.
enum Reading {
    Readable,
    Unreadable(CodecError),
    Panics,
}

/// A delivery that settles at once and logs how.
struct Claim {
    headers: HeaderSet,
    number: u8,
    reading: Reading,
    settled: Settled,
}

impl Claim {
    fn new(number: u8, reading: Reading, settled: &Settled) -> Self {
        Self {
            headers: HeaderSet::new(),
            number,
            reading,
            settled: Arc::clone(settled),
        }
    }

    fn log(&self, how: &str) {
        let entry = format!("{how} {}", self.number);
        self.settled.lock().expect("log mutex poisoned").push(entry);
    }
}

impl IncomingMessage for Claim {
    fn payload(&self) -> &[u8] {
        &[]
    }

    fn headers(&self) -> &HeaderSet {
        &self.headers
    }

    fn decode_error(&self) -> Option<&CodecError> {
        match &self.reading {
            Reading::Readable => None,
            Reading::Unreadable(error) => Some(error),
            Reading::Panics => panic!("the broker panics reading delivery {}", self.number),
        }
    }
}

impl Settle for Claim {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> + Send {
        self.log("ack");
        ready(Ok(()))
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> + Send {
        self.log(if requeue { "requeue" } else { "drop" });
        ready(Ok(()))
    }
}

/// A batch that lends one counted value per delivery.
struct Page {
    values: Vec<Counted>,
    claims: Vec<Claim>,
}

impl CarriesBatch<Counted> for Page {
    type Item = Counted;

    fn carried(&self) -> &[Counted] {
        &self.values
    }
}

impl BatchSlot for Page {
    type Message = Claim;

    fn with_capacity(size: NonZeroUsize) -> Self {
        Self {
            values: Vec::with_capacity(size.get()),
            claims: Vec::with_capacity(size.get()),
        }
    }

    fn hand_over(&mut self, taken: &mut Vec<Claim>) {
        self.values.clear();
        self.claims.hand_over(taken);
    }
}

/// The subscription such pages come from. The tests hand the dispatch a page directly, so its
/// streams stay empty.
struct Pages;

impl SubscriptionSource<ConnectedMemoryBroker> for Pages {
    type Subscriber = PageSubscriber;
    type Copies = NamedCopies;

    fn name(&self) -> &'static str {
        "pages"
    }

    fn subscribe(
        self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<PageSubscriber, MemoryError>> {
        ready(Ok(PageSubscriber))
    }
}

struct PageSubscriber;

impl Subscriber for PageSubscriber {
    type Message = Claim;
    type Error = Infallible;

    fn stream(&mut self) -> impl Stream<Item = Result<Claim, Infallible>> + Send + '_ {
        stream::empty()
    }
}

impl BatchSubscriber for PageSubscriber {
    type Batch = Page;

    fn batches(
        &mut self,
        _size: NonZeroUsize,
    ) -> impl BatchStream<Page, Error = Infallible> + Send + '_ {
        NoPages
    }
}

/// The batch stream of a subscription that never delivers.
struct NoPages;

impl BatchStream<Page> for NoPages {
    type Error = Infallible;

    fn poll_fill(
        self: Pin<&mut Self>,
        _cx: &mut TaskContext<'_>,
        _slot: &mut Page,
    ) -> Poll<Option<Result<(), Infallible>>> {
        Poll::Ready(None)
    }
}

/// A worker's taken batch for `handler`, sized for one delivery.
fn taken_for<Handler: BatchHandler<Page, (), ()>>(_handler: &Handler) -> Handler::Taken {
    Handler::taken(NonZeroUsize::MIN)
}

/// Dispatches one page of two counted values to a body that reads the slice and acks it, and
/// reports how many clones of the values the dispatch made.
async fn clones_made_dispatching(delivery: &Delivery<()>) -> usize {
    let clones = Arc::new(AtomicUsize::new(0));
    let mut page = Page {
        values: vec![Counted(Arc::clone(&clones)), Counted(Arc::clone(&clones))],
        claims: vec![
            Claim::new(1, Reading::Readable, &Settled::default()),
            Claim::new(2, Reading::Readable, &Settled::default()),
        ],
    };
    let handler = CarriedBatch::<Pages, ConnectedMemoryBroker, Counted, _>::over(
        |_values: &[Counted], _ctx: &mut Context| ready(HandlerOutcome::ack()),
    );
    let handler = Arc::new(handler);
    let mut taken = taken_for(&handler);
    run_batch(
        &handler,
        &mut page,
        &mut taken,
        &mut (),
        &mut BytesMut::new(),
        Places::none(),
        "pages",
        &(),
        delivery,
        &Tracked(TaskTracker::new()),
        &DispatchFailure::new(FailurePolicies::default(), Shutdown::new()),
    )
    .await;
    clones.load(Ordering::SeqCst)
}

#[tokio::test]
async fn a_batch_dispatched_with_no_harness_watching_is_not_copied() {
    assert_eq!(clones_made_dispatching(&Delivery::empty()).await, 0);
}

#[tokio::test]
async fn the_harness_keeps_one_clone_of_each_value_a_batch_lends() {
    let delivery = Delivery::empty();
    delivery.hooks.install(Coordinator::new(16));
    assert_eq!(clones_made_dispatching(&delivery).await, 2);
}

/// A panic while the page hands its deliveries over leaves the refusals made before it to the
/// decode policy: the panic policy settles the rest.
#[tokio::test]
async fn a_hand_over_panic_leaves_the_earlier_refusal_to_the_decode_policy() {
    let settled = Settled::default();
    let unreadable = Reading::Unreadable(CodecError::Decode(Box::from("not a row")));
    let mut page = Page {
        values: vec![Counted(Arc::default())],
        claims: vec![
            Claim::new(1, Reading::Readable, &settled),
            Claim::new(2, unreadable, &settled),
            Claim::new(3, Reading::Panics, &settled),
        ],
    };
    let handler = CarriedBatch::<Pages, ConnectedMemoryBroker, Counted, _>::over(
        |_values: &[Counted], _ctx: &mut Context| ready(HandlerOutcome::ack()),
    )
    .with_decode(FailurePolicy::Skip);
    let handler = Arc::new(handler);
    let mut taken = taken_for(&handler);
    let failure = DispatchFailure::new(
        FailurePolicies::default()
            .with_decode(FailurePolicy::Skip)
            .with_panic(FailurePolicy::Retry),
        Shutdown::new(),
    );
    run_batch(
        &handler,
        &mut page,
        &mut taken,
        &mut (),
        &mut BytesMut::new(),
        Places::none(),
        "pages",
        &(),
        &Delivery::empty(),
        &Tracked(TaskTracker::new()),
        &failure,
    )
    .await;

    let settled = settled.lock().expect("log mutex poisoned");
    assert_eq!(*settled, ["ack 2", "requeue 1", "requeue 3"]);
}
