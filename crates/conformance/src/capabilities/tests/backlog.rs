//! Subscriptions whose seek goes wrong with a backlog behind it.

use std::{
    collections::{BTreeSet, VecDeque},
    convert::Infallible,
    future::pending,
    iter,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    /// The delivery the client had already fetched before the seek still arrives after it. Only
    /// the seek forward catches it: after a seek back that record is past the position, where it
    /// is one more arrival of a record the log owes.
    KeepsPrefetch,
    /// Settling a delivery taken before a seek moves the subscription to just past it.
    LateSettlementMoves,
    /// Only handing back a delivery taken before a seek moves the subscription.
    LateHandBackMoves,
    /// Only an acknowledgement made before anything is read after the seek moves the subscription.
    LateAckBeforeReadingMoves,
    /// The transport hands out nothing more while a delivery made since the last seek is
    /// unsettled. One held across a seek does not count.
    OneInFlight,
    /// A subscription that was never sought leaves a record out.
    SkipsARecord,
    /// A seek leaves only a buffer's worth of the log to be read.
    LosesTail,
    /// The shutdown waits for a subscription that was sought and left unread.
    ShutdownWaitsForTheReader,
    /// The shutdown waits for the reader, which gets stuck only once its buffer has filled up.
    ShutdownWaitsOnceTheBufferIsFull,
    /// A delivery held across a seek arrives this many times more. Once is what a server that
    /// delivers at least once does. Only the seek forward catches a second copy: after a seek back
    /// it is past the position, where a held record may arrive three times.
    RepeatsHeld(usize),
    /// After a seek, runs of records come before the log from the position does, which may leave
    /// some out. A server may do this within limits, so some of these replays are lawful.
    Replays(Replay),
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

/// What a subscription delivers after a seek to a record `P`, every offset counted from `P`.
#[derive(Debug, Clone, Copy)]
struct Replay {
    /// Runs delivered first, each a start offset and a length. Then the log comes from `P`.
    early: &'static [(isize, usize)],
    /// What else is unusual about the subscription.
    quirk: Option<Quirk>,
    /// Offsets the log from `P` does not deliver, from and to.
    loses: (usize, usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Quirk {
    /// The replay, its runs and its losses, follows only a seek past the first record.
    OnlyAhead,
    /// An extra copy of a delivery held across a seek comes before anything else, the early runs
    /// included.
    CopiesHeld,
}

/// Runs that the log from the position follows whole.
const fn early(runs: &'static [(isize, usize)]) -> Replay {
    Replay {
        early: runs,
        quirk: None,
        loses: (0, 0),
    }
}

/// What a subscription's parts share: how many seeks were made, and whether anything was
/// delivered since the last one.
#[derive(Debug, Default)]
struct Shared {
    seeks: Mutex<usize>,
    read_since_seek: AtomicBool,
    filling: Filling,
    /// Deliveries made since the last seek and not settled yet, under [`Fault::OneInFlight`].
    unsettled: AtomicUsize,
    /// The payloads of the copies still to arrive, under [`Fault::RepeatsHeld`].
    copies: Mutex<Vec<Vec<u8>>>,
    replaying: Mutex<Replaying>,
    /// How many records the log holds.
    backlog: usize,
}

/// Where a [`Replay`] stands.
#[derive(Debug, Default)]
struct Replaying {
    /// The record sought.
    from: usize,
    /// The early runs still to come: the first record and how many are left.
    runs: VecDeque<(usize, usize)>,
    /// What the log from the position does not deliver.
    omits: BTreeSet<usize>,
}

impl Shared {
    fn seeks(&self) -> usize {
        *self.seeks.lock().expect("no panic under the lock")
    }

    fn replaying(&self) -> MutexGuard<'_, Replaying> {
        self.replaying.lock().expect("no panic under the lock")
    }

    /// Plans the deliveries after a seek to `from`, and returns where the reader goes first.
    fn plan(&self, replay: Replay, from: usize) -> usize {
        let mut state = self.replaying();
        state.from = from;
        let applies = from > 0 || replay.quirk != Some(Quirk::OnlyAhead);
        state.runs = replay
            .early
            .iter()
            .filter(|_| applies)
            // A run that would begin before the log does, or past its end, is not made.
            .filter_map(|&(offset, len)| Some((from.checked_add_signed(offset)?, len)))
            .filter(|&(first, _)| first < self.backlog)
            .collect();
        let lost = if applies { replay.loses } else { (0, 0) };
        state.omits = (from + lost.0..from + lost.1).collect();
        state.runs.front().map_or(from, |run| run.0)
    }

    /// Counts a delivery of the reader: `false` where the log from the position leaves it out.
    fn admit(&self, payload: &[u8]) -> bool {
        let mut state = self.replaying();
        if let Some(run) = state.runs.front_mut() {
            run.1 -= 1;
            return true;
        }
        !state.omits.contains(&index_of(payload))
    }

    /// Where the reader goes when a run is over: the next one, or the position.
    fn next_run(&self) -> Option<usize> {
        let mut state = self.replaying();
        if state.runs.front()?.1 > 0 {
            return None;
        }
        state.runs.pop_front();
        Some(state.runs.front().map_or(state.from, |run| run.0))
    }
}

fn index_of(payload: &[u8]) -> usize {
    let index = u64::from_be_bytes(payload.try_into().expect("an index"));
    usize::try_from(index).expect("an index fits")
}

struct StuckBroker {
    inner: MemoryBroker<Retaining>,
    fault: Option<Fault>,
    backlog: usize,
}

struct StuckConnected {
    inner: ConnectedMemoryBroker<Retaining>,
    fault: Option<Fault>,
    backlog: usize,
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
            backlog: self.backlog,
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
        let shared = Arc::new(Shared {
            backlog: connected.backlog,
            ..Shared::default()
        });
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
                    if matches!(fault, Some(Fault::OneInFlight))
                        && shared.unsettled.load(Ordering::SeqCst) > 0
                    {
                        // Only this task settles, so nothing can free the place while it waits.
                        pending::<()>().await;
                    }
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
                    let inner = loop {
                        if let Some(to) = shared.next_run() {
                            let to = MemoryPosition::sequence(to);
                            seeker.seek(to).await.expect("the position is retained");
                        }
                        let inner: MemoryMessage<Retaining> = match ahead.take() {
                            Some(fetched) => fetched,
                            None => match deliveries.next().await? {
                                Ok(next) => next,
                                Err(never) => match never {},
                            },
                        };
                        if matches!(fault, Some(Fault::SkipsARecord))
                            && shared.seeks() == 0
                            && index_of(inner.payload()) == 1
                        {
                            inner.ack().await.expect("the double's own ack");
                            continue;
                        }
                        if !matches!(fault, Some(Fault::Replays(_)))
                            || shared.admit(inner.payload())
                        {
                            break inner;
                        }
                        inner.ack().await.expect("the double's own ack");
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
                    if matches!(fault, Some(Fault::OneInFlight)) {
                        shared.unsettled.fetch_add(1, Ordering::SeqCst);
                    }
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
            self.shared.unsettled.store(0, Ordering::SeqCst);
            self.shared.read_since_seek.store(false, Ordering::SeqCst);
            *seeks - 1
        };
        let to = match (self.fault, to) {
            (Some(Fault::Replays(replay)), MemoryPosition::Sequence(from)) => {
                MemoryPosition::sequence(self.shared.plan(replay, from))
            }
            (_, to) => to,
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
        (faulty && self.shared.seeks() > self.seeks_at_delivery)
            .then(|| MemoryPosition::sequence(index_of(&self.payload) + 1))
    }

    /// Frees the place of this delivery, under [`Fault::OneInFlight`].
    fn leaves_flight(&self) {
        if matches!(self.fault, Some(Fault::OneInFlight))
            && self.shared.seeks() == self.seeks_at_delivery
        {
            self.shared.unsettled.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Queues the copies of a delivery settled after a seek, under the fault that repeats it. They
    /// arrive before anything else.
    fn repeat_if_held(&self) {
        let times = match self.fault {
            Some(Fault::RepeatsHeld(times)) => times,
            Some(Fault::Replays(replay)) if replay.quirk == Some(Quirk::CopiesHeld) => 1,
            _ => 0,
        };
        if times > 0 && self.inner.is_some() && self.shared.seeks() > self.seeks_at_delivery {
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
        self.leaves_flight();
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
        self.leaves_flight();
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
    check_over(fault, BACKLOG).await;
}

async fn check_over(fault: Option<Fault>, backlog: NonZeroUsize) {
    seeking_with_backlog(
        move || StuckBroker {
            inner: MemoryBroker::retaining(Retention::Messages(backlog)),
            fault,
            backlog: backlog.get(),
        },
        move |name| StuckSource {
            name: name.to_owned(),
            fault,
        },
        |connected: &StuckConnected| -> MemoryPublisher { connected.inner.publisher() },
        backlog,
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
async fn seeking_with_backlog_accepts_one_delivery_in_flight_at_a_time() {
    check(Some(Fault::OneInFlight)).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_one_more_copy_of_a_held_delivery() {
    check(Some(Fault::RepeatsHeld(1))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "record 0 arrived again from before the position 100: the one extra copy"
)]
async fn seeking_with_backlog_catches_a_second_copy_of_a_held_delivery() {
    check(Some(Fault::RepeatsHeld(2))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "nothing from before the seek may follow it: record 1 arrived, from before"
)]
async fn seeking_with_backlog_catches_an_old_delivery_after_the_seek() {
    check(Some(Fault::KeepsPrefetch)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "(settling the delivery held across the seek must not move the new position): record 1 \
                arrived, from before the position 100"
)]
async fn seeking_with_backlog_catches_a_late_settlement_that_moves_the_position() {
    check(Some(Fault::LateSettlementMoves)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 0 of 200 never arrived")]
async fn seeking_with_backlog_catches_a_late_hand_back_that_moves_the_position() {
    check(Some(Fault::LateHandBackMoves)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "before reading on (settling the delivery held across the seek must not move the new \
                position): nothing arrived within 10s; record 0 of 200 never arrived"
)]
async fn seeking_with_backlog_catches_a_late_ack_before_reading_that_moves_the_position() {
    check(Some(Fault::LateAckBeforeReadingMoves)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "the published backlog: record 2 arrived where 1 was due")]
async fn seeking_with_backlog_catches_a_record_skipped_before_any_seek() {
    check(Some(Fault::SkipsARecord)).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "read to its end after a seek): nothing arrived within 10s; record 13 of 200"
)]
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

/// A replay of these runs, the last of which may reach the end of the log, with the log from the
/// position leaving out `loses`.
const fn replay(runs: &'static [(isize, usize)], loses: (usize, usize)) -> Fault {
    Fault::Replays(Replay {
        loses,
        ..early(runs)
    })
}

/// Deliveries from the runs, and copies of the deliveries held across a seek ahead of them.
const fn copied(runs: &'static [(isize, usize)]) -> Fault {
    Fault::Replays(Replay {
        quirk: Some(Quirk::CopiesHeld),
        ..early(runs)
    })
}

/// The whole log the live server sent after a seek to 100: `100, 501..600, 101..500, 601..899`,
/// counted from the position, the records after it following.
const SERVER_FIRST: &[(isize, usize)] = &[(0, 1), (401, 100), (1, 400), (501, usize::MAX)];

/// The other order it sent: `500..599, 100, 100..499, 600..899`.
const SERVER_SECOND: &[(isize, usize)] = &[(400, 100), (0, 1), (0, 400), (500, usize::MAX)];

/// Long enough for every run of [`SERVER_FIRST`] and [`SERVER_SECOND`] behind a seek to its middle.
const SERVER_BACKLOG: NonZeroUsize = nonzero!(1600);

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_the_first_order_of_a_live_server() {
    check_over(Some(replay(SERVER_FIRST, (0, 0))), SERVER_BACKLOG).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_the_second_order_of_a_live_server() {
    check_over(Some(replay(SERVER_SECOND, (0, 0))), SERVER_BACKLOG).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_an_early_run_from_the_middle() {
    check(Some(replay(&[(5, 10)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_an_early_run_from_the_position() {
    check(Some(replay(&[(0, 10)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_two_early_runs() {
    check(Some(replay(&[(5, 10), (30, 10)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_an_early_run_with_a_gap() {
    check(Some(replay(&[(5, 5), (11, 4)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_a_log_without_what_an_early_run_delivered() {
    check(Some(replay(&[(5, 10)], (5, 15)))).await;
}

#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_a_copy_of_a_held_delivery_before_an_early_run() {
    check(Some(copied(&[(5, 10)]))).await;
}

/// Record 101 is held across the seek back: it comes early, in the log, and once more after it
/// is handed back.
#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_a_third_arrival_of_a_held_delivery() {
    check(Some(copied(&[(101, 1)]))).await;
}

/// The record at the position comes after everything else, and nothing is left to read.
#[tokio::test(start_paused = true)]
async fn seeking_with_backlog_accepts_the_record_at_the_position_arriving_last() {
    let last = Replay {
        quirk: Some(Quirk::OnlyAhead),
        loses: (0, BACKLOG.get()),
        ..early(&[(1, 99), (0, 1)])
    };
    check(Some(Fault::Replays(last))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "record 101 arrived a fourth time, and after a seek it may arrive at most 3 times"
)]
async fn seeking_with_backlog_catches_a_fourth_arrival_of_a_held_delivery() {
    check(Some(copied(&[(101, 1), (101, 1)]))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "record 5 arrived a third time, and after a seek it may arrive at most 2 times"
)]
async fn seeking_with_backlog_catches_a_third_arrival_of_a_record() {
    check(Some(replay(&[(5, 1), (5, 1)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 95 arrived, from before the position 100")]
async fn seeking_with_backlog_catches_an_early_run_from_before_the_position() {
    check(Some(replay(&[(-5, 10)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "after a seek forward: record 95 arrived, from before the position 100")]
async fn seeking_with_backlog_catches_an_early_run_that_jumps_back_before_the_position() {
    check(Some(replay(&[(0, 2), (-5, 1)], (0, 0)))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 60 of 200 never arrived")]
async fn seeking_with_backlog_catches_a_lost_record() {
    check(Some(replay(&[], (60, 61)))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 40 of 200 never arrived")]
async fn seeking_with_backlog_catches_a_record_lost_after_an_early_run() {
    check(Some(replay(&[(5, 10)], (40, 41)))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 150 of 200 never arrived")]
async fn seeking_with_backlog_catches_a_tail_lost_after_an_early_run() {
    check(Some(replay(&[(5, 10)], (150, 200)))).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "the first delivery: nothing arrived within 10s; record 0 of 200 never arrived"
)]
async fn seeking_with_backlog_catches_a_seek_that_lands_past_its_position() {
    check(Some(replay(&[(5, usize::MAX)], (0, 0)))).await;
}

/// The run goes on to the end, so the record at the position sought never comes.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "record 100 of 200 never arrived")]
async fn seeking_with_backlog_catches_a_seek_forward_that_lands_past_its_position() {
    let ahead = Replay {
        quirk: Some(Quirk::OnlyAhead),
        ..early(&[(5, usize::MAX)])
    };
    check(Some(Fault::Replays(ahead))).await;
}
