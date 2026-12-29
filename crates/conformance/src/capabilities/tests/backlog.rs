//! Subscriptions whose seek goes wrong with a backlog behind it.

use std::{
    convert::Infallible,
    future::pending,
    iter,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::{FutureExt, Stream, StreamExt, stream};
use tokio::time::Instant;

use crate::capabilities::seeking_with_backlog;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryMessage, MemoryPosition,
    MemoryPublisher, MemorySeeker, MemorySubscriber, Retaining, Retention,
};
use ruststream_core::{
    AckError, AddressedCopies, Broker, ConnectedBroker, HeaderMap, IncomingMessage, Positioned,
    Seekable, Seeker, Settle, Subscribe, Subscriber, SubscriptionSource, nonzero,
};

/// Far more than any buffer between a reader and its handler, so a seek has a backlog behind it.
const BACKLOG: NonZeroUsize = nonzero!(200);

/// How long the double's reader takes to fill its buffer, the way one that fetches over a network
/// does.
const FILL_TIME: Duration = Duration::from_millis(200);

/// What the double gets wrong, or does that the suite has to accept.
#[derive(Debug, Clone, Copy)]
enum Fault {
    /// A seek waits for the reader, which is stuck behind the backlog until somebody reads.
    SeekWaitsForTheReader,
    /// A seek waits for the reader, which gets stuck only once its buffer has filled up.
    SeekWaitsOnceTheBufferIsFull,
    /// The same, but only a seek back waits.
    SeekBackWaitsOnceTheBufferIsFull,
    /// The delivery the client had already fetched before the seek still arrives after it.
    KeepsPrefetch,
    /// Settling a delivery taken before a seek moves the subscription to just past it.
    LateSettlementMoves,
    /// Only handing back a delivery taken before a seek moves the subscription.
    LateHandBackMoves,
    /// Only an acknowledgement made before anything is read after the seek moves the subscription.
    LateAckBeforeReadingMoves,
    /// A seek leaves only a buffer's worth of the log to be read.
    LosesTail,
    /// The shutdown waits for a subscription that was sought and left unread.
    ShutdownWaitsForTheReader,
    /// The shutdown waits for the reader, which gets stuck only once its buffer has filled up.
    ShutdownWaitsOnceTheBufferIsFull,
    /// A delivery held across a seek arrives this many times more. Once is what a server that
    /// delivers at least once does.
    RepeatsHeld(usize),
}

/// When the reader last started on an empty buffer: at the first delivery, and at every seek.
#[derive(Debug, Clone, Default)]
struct Filling(Arc<Mutex<Option<Instant>>>);

impl Filling {
    fn start(&self) {
        *self.0.lock().expect("no panic under the lock") = Some(Instant::now());
    }

    fn start_if_idle(&self) {
        self.0
            .lock()
            .expect("no panic under the lock")
            .get_or_insert_with(Instant::now);
    }

    fn is_full(&self) -> bool {
        self.0
            .lock()
            .expect("no panic under the lock")
            .is_some_and(|since| since.elapsed() >= FILL_TIME)
    }
}

/// What a subscription's parts share: how many seeks were made, and whether anything was
/// delivered since the last one.
#[derive(Debug, Default)]
struct Shared {
    seeks: Mutex<usize>,
    read_since_seek: AtomicBool,
    filling: Filling,
    /// The payloads of the copies still to arrive, under [`Fault::RepeatsHeld`].
    copies: Mutex<Vec<Vec<u8>>>,
}

impl Shared {
    fn seeks(&self) -> usize {
        *self.seeks.lock().expect("no panic under the lock")
    }
}

struct StuckBroker {
    inner: MemoryBroker<Retaining>,
    fault: Option<Fault>,
}

struct StuckConnected {
    inner: ConnectedMemoryBroker<Retaining>,
    fault: Option<Fault>,
    /// The buffer of the newest subscription.
    filling: Mutex<Filling>,
}

impl Broker for StuckBroker {
    type Error = MemoryError;
    type Connected = StuckConnected;

    async fn connect(self) -> Result<StuckConnected, MemoryError> {
        Ok(StuckConnected {
            inner: self.inner.connect().await?,
            fault: self.fault,
            filling: Mutex::default(),
        })
    }
}

impl ConnectedBroker for StuckConnected {
    type Error = MemoryError;
    type Closed = ();

    async fn shutdown(self) -> Result<(), MemoryError> {
        let stuck = match self.fault {
            Some(Fault::ShutdownWaitsForTheReader) => true,
            Some(Fault::ShutdownWaitsOnceTheBufferIsFull) => self
                .filling
                .lock()
                .expect("no panic under the lock")
                .is_full(),
            _ => false,
        };
        if stuck {
            pending::<()>().await;
        }
        self.inner.shutdown().await.map(drop)
    }
}

struct StuckSource {
    name: String,
    fault: Option<Fault>,
}

impl SubscriptionSource<StuckConnected> for StuckSource {
    type Subscriber = StuckSubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        &self.name
    }

    async fn subscribe(self, connected: &StuckConnected) -> Result<StuckSubscriber, MemoryError> {
        let shared = Arc::<Shared>::default();
        *connected.filling.lock().expect("no panic under the lock") = shared.filling.clone();
        Ok(StuckSubscriber {
            inner: Subscribe::subscribe(&connected.inner, &self.name).await?,
            fault: self.fault,
            shared,
        })
    }
}

struct StuckSubscriber {
    inner: MemorySubscriber<Retaining>,
    fault: Option<Fault>,
    shared: Arc<Shared>,
}

impl Subscriber for StuckSubscriber {
    type Message = StuckMessage;
    type Error = Infallible;

    fn stream(&mut self) -> impl Stream<Item = Result<StuckMessage, Self::Error>> + Send + '_ {
        let fault = self.fault;
        let shared = Arc::clone(&self.shared);
        let seeker = self.inner.seeker();
        let deliveries = Box::pin(self.inner.stream());
        stream::unfold(
            (deliveries, None, 0_usize),
            move |(mut deliveries, mut ahead, mut read_since): (_, Option<_>, usize)| {
                let shared = Arc::clone(&shared);
                let seeker = seeker.clone();
                async move {
                    let copy = shared.copies.lock().expect("no panic under the lock").pop();
                    if let Some(payload) = copy {
                        let msg = StuckMessage {
                            payload,
                            headers: HeaderMap::new(),
                            inner: None,
                            fault,
                            seeks_at_delivery: shared.seeks(),
                            shared,
                            seeker,
                        };
                        return Some((Ok(msg), (deliveries, ahead, read_since)));
                    }
                    if matches!(fault, Some(Fault::LosesTail)) && shared.seeks() > 1 {
                        // The startup seek is the first one; the buffer behind a later one is
                        // all that arrives.
                        if read_since == 16 {
                            pending::<()>().await;
                        }
                        read_since += 1;
                    }
                    let inner: MemoryMessage<Retaining> = match ahead.take() {
                        Some(fetched) => fetched,
                        None => match deliveries.next().await? {
                            Ok(next) => next,
                            Err(never) => match never {},
                        },
                    };
                    if matches!(fault, Some(Fault::KeepsPrefetch)) {
                        ahead = deliveries
                            .next()
                            .now_or_never()
                            .flatten()
                            .map(|next| match next {
                                Ok(next) => next,
                                Err(never) => match never {},
                            });
                    }
                    shared.read_since_seek.store(true, Ordering::SeqCst);
                    shared.filling.start_if_idle();
                    let msg = StuckMessage {
                        payload: inner.payload().to_vec(),
                        headers: inner.headers().clone(),
                        inner: Some(inner),
                        fault,
                        seeks_at_delivery: shared.seeks(),
                        shared,
                        seeker,
                    };
                    Some((Ok(msg), (deliveries, ahead, read_since)))
                }
            },
        )
    }
}

impl Seekable for StuckSubscriber {
    type Seeker = StuckSeeker;

    fn seeker(&self) -> StuckSeeker {
        StuckSeeker {
            inner: self.inner.seeker(),
            fault: self.fault,
            shared: Arc::clone(&self.shared),
        }
    }
}

#[derive(Clone)]
struct StuckSeeker {
    inner: MemorySeeker,
    fault: Option<Fault>,
    shared: Arc<Shared>,
}

impl Seeker for StuckSeeker {
    type Position = MemoryPosition;
    type Error = MemoryError;

    async fn seek(&self, to: MemoryPosition) -> Result<(), MemoryError> {
        let earlier = {
            let mut seeks = self.shared.seeks.lock().expect("no panic under the lock");
            *seeks += 1;
            self.shared.read_since_seek.store(false, Ordering::SeqCst);
            *seeks - 1
        };
        // The seek made before anything is read finds the reader idle.
        let stuck = match self.fault {
            Some(Fault::SeekWaitsForTheReader) => earlier > 0,
            Some(Fault::SeekWaitsOnceTheBufferIsFull) => self.shared.filling.is_full(),
            // The startup seek and the seek forward are the first two.
            Some(Fault::SeekBackWaitsOnceTheBufferIsFull) => {
                earlier > 1 && self.shared.filling.is_full()
            }
            _ => false,
        };
        if stuck {
            pending::<()>().await;
        }
        self.shared.filling.start();
        self.inner.seek(to).await
    }
}

struct StuckMessage {
    payload: Vec<u8>,
    headers: HeaderMap,
    /// `None` for a copy the double made up.
    inner: Option<MemoryMessage<Retaining>>,
    fault: Option<Fault>,
    seeks_at_delivery: usize,
    shared: Arc<Shared>,
    seeker: MemorySeeker,
}

impl StuckMessage {
    /// Where settling this delivery moves the subscription, under a fault that moves it.
    fn moves_to(&self, handed_back: bool) -> Option<MemoryPosition> {
        let faulty = match self.fault {
            Some(Fault::LateSettlementMoves) => true,
            Some(Fault::LateHandBackMoves) => handed_back,
            Some(Fault::LateAckBeforeReadingMoves) => {
                !handed_back && !self.shared.read_since_seek.load(Ordering::SeqCst)
            }
            _ => false,
        };
        (faulty && self.shared.seeks() > self.seeks_at_delivery).then(|| {
            let index = u64::from_be_bytes(self.payload.as_slice().try_into().expect("an index"));
            let index = usize::try_from(index).expect("an index fits");
            MemoryPosition::sequence(index + 1)
        })
    }

    /// Queues the copies of a delivery settled after a seek, under the fault that repeats it.
    fn repeat_if_held(&self) {
        if let (Some(Fault::RepeatsHeld(times)), true) = (
            self.fault,
            self.inner.is_some() && self.shared.seeks() > self.seeks_at_delivery,
        ) {
            self.shared
                .copies
                .lock()
                .expect("no panic under the lock")
                .extend(iter::repeat_n(self.payload.clone(), times));
        }
    }
}

impl IncomingMessage for StuckMessage {
    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

impl Settle for StuckMessage {
    async fn ack(self) -> Result<(), AckError> {
        let moves = self.moves_to(false);
        self.repeat_if_held();
        let seeker = self.seeker.clone();
        if let Some(inner) = self.inner {
            inner.ack().await?;
        }
        if let Some(to) = moves {
            seeker.seek(to).await.expect("the position is retained");
        }
        Ok(())
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        let moves = self.moves_to(true);
        self.repeat_if_held();
        let seeker = self.seeker.clone();
        if let Some(inner) = self.inner {
            inner.nack(requeue).await?;
        }
        if let Some(to) = moves {
            seeker.seek(to).await.expect("the position is retained");
        }
        Ok(())
    }
}

impl Positioned for StuckMessage {
    type Position = MemoryPosition;

    fn position(&self) -> MemoryPosition {
        self.inner
            .as_ref()
            .expect("the suite asks only the log for positions")
            .position()
    }
}

async fn check(fault: Option<Fault>) {
    seeking_with_backlog(
        move || StuckBroker {
            inner: MemoryBroker::retaining(Retention::Messages(BACKLOG)),
            fault,
        },
        move |name| StuckSource {
            name: name.to_owned(),
            fault,
        },
        |connected: &StuckConnected| -> MemoryPublisher { connected.inner.publisher() },
        BACKLOG,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn memory_broker_passes_seeking_with_backlog() {
    check(None).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "it must not wait for the subscription to be read")]
async fn seeking_with_backlog_catches_a_seek_that_waits_for_the_reader() {
    check(Some(Fault::SeekWaitsForTheReader)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "a seek with the first delivery held and the rest of the backlog unread")]
async fn seeking_with_backlog_catches_a_seek_that_waits_once_the_buffer_is_full() {
    check(Some(Fault::SeekWaitsOnceTheBufferIsFull)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "a seek back with a delivery held (it must not wait")]
async fn seeking_with_backlog_catches_a_seek_back_that_waits_once_the_buffer_is_full() {
    check(Some(Fault::SeekBackWaitsOnceTheBufferIsFull)).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_one_more_copy_of_a_held_delivery() {
    check(Some(Fault::RepeatsHeld(1))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 0 arrived where record 101 was due")]
async fn seeking_with_backlog_catches_a_second_copy_of_a_held_delivery() {
    check(Some(Fault::RepeatsHeld(2))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "nothing from before the seek may follow it")]
async fn seeking_with_backlog_catches_an_old_delivery_after_the_seek() {
    check(Some(Fault::KeepsPrefetch)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "acknowledging the delivery held across the seek (settling")]
async fn seeking_with_backlog_catches_a_late_settlement_that_moves_the_position() {
    check(Some(Fault::LateSettlementMoves)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "after a seek back with the held delivery handed back")]
async fn seeking_with_backlog_catches_a_late_hand_back_that_moves_the_position() {
    check(Some(Fault::LateHandBackMoves)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "acknowledging the delivery held across the seek before reading on")]
async fn seeking_with_backlog_catches_a_late_ack_before_reading_that_moves_the_position() {
    check(Some(Fault::LateAckBeforeReadingMoves)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "the log must be read to its end after a seek")]
async fn seeking_with_backlog_catches_a_lost_tail() {
    check(Some(Fault::LosesTail)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "after a seek with the backlog unread: shutdown hung")]
async fn seeking_with_backlog_catches_a_shutdown_that_hangs() {
    check(Some(Fault::ShutdownWaitsForTheReader)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "after a seek with the backlog unread: shutdown hung")]
async fn seeking_with_backlog_catches_a_shutdown_that_hangs_once_the_buffer_is_full() {
    check(Some(Fault::ShutdownWaitsOnceTheBufferIsFull)).await;
}
