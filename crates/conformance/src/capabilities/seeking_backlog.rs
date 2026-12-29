//! The seeking suite with a long backlog behind the seek.

use std::{collections::BTreeSet, fmt::Debug, num::NonZeroUsize, pin::pin, time::Duration};

use futures::Stream;
use tokio::time::sleep;

use super::{
    RESUBSCRIBE_TIMEOUT, STEP_TIMEOUT, SeekPosition, ack_or_unsupported, expect_within,
    nack_requeue, publish_all, within,
};
use crate::helpers::unique_subject;
use crate::lifecycle::shutdown_within;
use ruststream_core::{
    Connected, IncomingMessage, Positioned, Publisher, Seekable, Seeker, SendBroker, Settle,
    Subscriber, SubscriptionSource,
};

/// The shortest backlog that leaves every step something behind it.
const MIN_BACKLOG: usize = 8;

/// How long a delivery is held, with nothing read, before a seek or the shutdown. A reader that
/// waits for room gets stuck only once the buffers behind it are full, and nothing the suite can
/// observe says when that is.
const HOLD: Duration = Duration::from_secs(1);

const LABEL: &str = "seeking_with_backlog";

/// Verifies that a seek with a long backlog behind it returns and moves the subscription.
///
/// A service seeks from a handler, and with one worker nothing else is read until the handler
/// returns. The suite does the same with `backlog` messages published: it takes a delivery, holds
/// it for a second, reads nothing else and awaits the seek: a broker's reader has that long to fill
/// its buffers, and one that gets stuck on a full buffer is caught. The seek back is made from the
/// middle of the log, with a little under half of the backlog unread. Pass well over twice what any
/// buffer between the broker's reader and the handler holds (a channel of the crate, a client's
/// prefetch), and no more than the subscription retains, which only the broker's crate knows. Run
/// it beside [`seeking`](super::seeking), and over the in-process form too.
///
/// The steps, each under a timeout:
///
/// - a seek with a delivery held and the backlog unread returns, forward to a position captured
///   on an earlier subscription, and back to the position of the first delivery;
/// - the deliveries after it come from the new position, in order, and nothing from before it
///   (one early run aside, see below);
/// - the held delivery, acknowledged or handed back after the seek, does not move the new
///   position (a transport that answers [`AckError::Unsupported`] passes);
/// - the log reads to its end after a seek;
/// - the broker shuts down after a seek with the backlog unread.
///
/// A server that delivers at least once may repeat what was in flight. The suite therefore
/// accepts one more copy of each delivery that was held unacknowledged or handed back, at any
/// place after the seek that follows. A seek may also be followed by one early run, records in a
/// row from the new position or past it, before the log comes from that position in order, where
/// a record acknowledged from that run may be left out. Every other delivery has to be the next
/// one of the log: nothing from before the position, no record lost and no second early run.
///
/// The suite publishes `backlog` messages and reads a little over twice as many: the whole log
/// on an earlier subscription, and again after the seek back. A live broker that answers one
/// record per request pays that in round trips.
///
/// # Examples
///
/// ```no_run
/// # async fn run() {
/// use ruststream::conformance::capabilities;
/// use ruststream::memory::{MemoryBroker, MemorySource, Retention};
/// use ruststream::nonzero;
///
/// capabilities::seeking_with_backlog(
///     || MemoryBroker::retaining(Retention::Messages(nonzero!(1000))),
///     |name| MemorySource::new(name),
///     |broker| broker.publisher(),
///     nonzero!(1000),
/// )
/// .await;
/// # }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if any step violates the contract, or if `backlog` is
/// below 8.
///
/// [`AckError::Unsupported`]: ruststream_core::AckError::Unsupported
pub async fn seeking_with_backlog<B, MkBroker, Src, MkSrc, Pub, MkPub>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_publisher: MkPub,
    backlog: NonZeroUsize,
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: SubscriptionSource<Connected<B>> + Send,
    Src::Subscriber: Seekable + Send,
    <Src::Subscriber as Subscriber>::Message:
        Positioned<Position = <<Src::Subscriber as Seekable>::Seeker as Seeker>::Position>,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let backlog = backlog.get();
    assert!(
        backlog >= MIN_BACKLOG,
        "{LABEL}: a backlog of at least {MIN_BACKLOG} messages is needed, got {backlog}",
    );
    let subject = unique_subject("conformance.seeking_with_backlog");

    let connected = within(make_broker().connect(), "seeking_with_backlog: connect")
        .await
        .expect("broker must connect");
    let publisher = make_publisher(&connected);

    // The positions come from an earlier subscription, so that the one under test has read
    // nothing but its first delivery when it seeks forward.
    let earlier = within(
        make_source(&subject).subscribe(&connected),
        "seeking_with_backlog: subscribe",
    )
    .await
    .expect("subscription must open after connect");
    let (starts, far) = capture_positions(earlier, &publisher, &subject, backlog).await;

    let mut subscriber = within(
        make_source(&subject).subscribe(&connected),
        "seeking_with_backlog: the second subscribe",
    )
    .await
    .expect("a second subscription to the same subject must open");
    seek_beside_backlog(&mut subscriber, starts, far, backlog).await;

    shutdown_within(
        connected,
        "seeking_with_backlog: after a seek with the backlog unread",
    )
    .await;
}

/// Publishes the backlog and reads all of it, returning the position of the first record, once for
/// each seek back to it, and the position of the middle one. The subscription is consumed, so it
/// is gone when this returns: with nothing left unread behind it, the next one owes nothing to how
/// this one is dropped.
async fn capture_positions<Sub, Pub>(
    mut subscriber: Sub,
    publisher: &Pub,
    subject: &str,
    backlog: usize,
) -> ([SeekPosition<Sub>; 3], SeekPosition<Sub>)
where
    Sub: Seekable,
    Sub::Message: Positioned<Position = SeekPosition<Sub>>,
    Pub: Publisher,
{
    let records: Vec<[u8; 8]> = (0..backlog).map(|i| (i as u64).to_be_bytes()).collect();
    let records: Vec<&[u8]> = records.iter().map(<[u8; 8]>::as_slice).collect();
    publish_all(publisher, subject, &records).await;

    let mut stream = pin!(subscriber.stream());
    let mut log = Log::new(&mut stream, backlog);
    let (mut starts, mut far) = (None, None);
    for _ in 0..backlog {
        let what = "seeking_with_backlog: the published backlog";
        let (msg, record) = log.step(what).await;
        if record == 0 {
            starts = Some([msg.position(), msg.position(), msg.position()]);
        } else if record == backlog / 2 {
            far = Some(msg.position());
        }
        log.ack(msg, LABEL).await;
    }
    starts
        .zip(far)
        .expect("a backlog of MIN_BACKLOG has a first and a middle record")
}

/// The three seeks, each made with a delivery held and records unread behind it: forward with an
/// acknowledgement, back with a hand back, and back from the end of the log.
async fn seek_beside_backlog<Sub>(
    subscriber: &mut Sub,
    [start, back, back_again]: [SeekPosition<Sub>; 3],
    far: SeekPosition<Sub>,
    backlog: usize,
) where
    Sub: Seekable,
    Sub::Message: Positioned<Position = SeekPosition<Sub>>,
{
    let middle = backlog / 2;
    let seeker = subscriber.seeker();
    seek(
        &seeker,
        start,
        "seeking_with_backlog: a seek right after subscribing, with the backlog unread (it must not \
         wait for the subscription to be read)",
    )
    .await;

    let mut stream = pin!(subscriber.stream());
    let mut log = Log::new(&mut stream, backlog);
    log.sought(0);
    let (held, held_record) = log
        .reach_position("seeking_with_backlog: the first delivery")
        .await;

    sleep(HOLD).await;

    // Forward, with the whole backlog unread. What comes first is read before the held delivery
    // is settled, so a failure here is the seek's and one below the settlement's.
    log.may_repeat(held_record);
    log.sought(middle);
    seek(
        &seeker,
        far,
        "seeking_with_backlog: a seek with the first delivery held and the rest of the backlog \
         unread (it must not wait for the subscription to be read)",
    )
    .await;
    let (moved, _) = log
        .reach_position(
            "seeking_with_backlog: after a seek forward, where nothing from before the seek may \
             follow it",
        )
        .await;
    ack_or_unsupported(
        held,
        "seeking_with_backlog: the delivery held across a seek",
    )
    .await;
    log.ack(moved, LABEL).await;
    let (msg, _) = log
        .step(
            "seeking_with_backlog: acknowledging the delivery held across the seek (settling the \
             delivery held across the seek must not move the new position)",
        )
        .await;
    log.ack(msg, LABEL).await;

    seek_back_from_middle(&seeker, &mut log, back, back_again).await;
}

/// Seeks back with the held delivery handed back and reads the log to its end, then seeks back
/// once more with the last record held. The rest of the backlog stays unread for the shutdown.
async fn seek_back_from_middle<S, K, M, E>(
    seeker: &K,
    log: &mut Log<'_, S>,
    back: K::Position,
    back_again: K::Position,
) where
    K: Seeker,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: IncomingMessage + Settle,
    E: Debug,
{
    // The held delivery is handed back before anything is read, the way a handler seeks, returns
    // and asks for a retry.
    let (held, held_record) = log.step("seeking_with_backlog: after a seek forward").await;
    sleep(HOLD).await;
    log.may_repeat(held_record);
    log.sought(0);
    seek(
        seeker,
        back,
        "seeking_with_backlog: a seek back with a delivery held (it must not wait for the \
         subscription to be read)",
    )
    .await;
    nack_requeue(
        held,
        "seeking_with_backlog: the delivery held across a seek",
    )
    .await;
    let (held, held_record) = loop {
        let (msg, record) = log
            .step(
                "seeking_with_backlog: after a seek back with the held delivery handed back \
                 (settling the delivery held across the seek must not move the new position, and \
                 the log must be read to its end after a seek)",
            )
            .await;
        if log.read_through() {
            break (msg, record);
        }
        log.ack(msg, LABEL).await;
    };

    // The same for an acknowledgement made before anything is read.
    log.may_repeat(held_record);
    log.sought(0);
    seek(
        seeker,
        back_again,
        "seeking_with_backlog: a seek back from the end of the log with a delivery held",
    )
    .await;
    ack_or_unsupported(
        held,
        "seeking_with_backlog: the delivery held across a seek",
    )
    .await;
    let (msg, _) = log
        .reach_position(
            "seeking_with_backlog: acknowledging the delivery held across the seek before \
             reading on (settling the delivery held across the seek must not move the new \
             position)",
        )
        .await;
    log.ack(msg, LABEL).await;
    // The shutdown that follows finds the reader where a second of an unread backlog leaves it.
    sleep(HOLD).await;
}

/// Awaits a seek that must be accepted.
async fn seek<S: Seeker>(seeker: &S, to: S::Position, what: &str) {
    within(seeker.seek(to), what)
        .await
        .unwrap_or_else(|err| panic!("{what}: refused: {err}"));
}

/// Where the deliveries stand after the last seek. The rule: after a seek, the log may start over
/// from the position once, after records in a row from the position or past it (the early run).
#[derive(Debug, Clone, Copy)]
enum Run {
    /// A seek was made and nothing has arrived since.
    Sought,
    /// The first run since the seek, which the log may still start over.
    First { at_position: bool },
    /// The log from the position in order. Nothing may start over.
    Log,
}

/// Reads a subscription of the backlog, where each record carries its index.
struct Log<'a, S> {
    stream: &'a mut S,
    backlog: usize,
    /// Records that may arrive once more: each was in flight across a seek.
    repeats: Vec<usize>,
    /// The record of the position last sought.
    from: usize,
    /// The record after the last one delivered in order.
    due: usize,
    run: Run,
    /// Acknowledged records, which a log that starts over may leave out.
    left_out: BTreeSet<usize>,
}

impl<'a, S> Log<'a, S> {
    /// The log of a subscription that was not sought: from the first record, in order.
    const fn new(stream: &'a mut S, backlog: usize) -> Self {
        Self {
            stream,
            backlog,
            repeats: Vec::new(),
            from: 0,
            due: 0,
            run: Run::Log,
            left_out: BTreeSet::new(),
        }
    }

    fn may_repeat(&mut self, record: usize) {
        self.repeats.push(record);
    }

    /// A seek to the record `position` is about to be made.
    fn sought(&mut self, position: usize) {
        self.from = position;
        self.due = position;
        self.run = Run::Sought;
        self.left_out.clear();
    }

    /// Whether the deliveries are known to be at the position or in the log that runs from it.
    const fn at_position(&self) -> bool {
        matches!(self.run, Run::Log | Run::First { at_position: true })
    }

    /// The record that has to arrive sooner or later.
    fn owed(&self) -> usize {
        if !self.at_position() {
            return self.from;
        }
        (self.due..self.backlog)
            .find(|record| !self.left_out.contains(record))
            .unwrap_or(self.backlog)
    }

    /// Whether the log from the position has been read to its end.
    fn read_through(&self) -> bool {
        self.at_position() && self.owed() == self.backlog
    }

    /// Moves the log past `record` if it may arrive next.
    fn takes(&mut self, record: usize) -> bool {
        let skips = |first: usize| {
            first <= record && (first..record).all(|record| self.left_out.contains(&record))
        };
        let next = match self.run {
            Run::Sought if record == self.from => Run::First { at_position: true },
            Run::First { at_position } if record == self.due => Run::First { at_position },
            Run::Log if skips(self.due) => Run::Log,
            // An extra copy of what was in flight, not the start of a run.
            _ if self.repeats.contains(&record) => return false,
            Run::Sought if record > self.from => Run::First { at_position: false },
            Run::First { .. } if skips(self.from) => Run::Log,
            _ => return false,
        };
        self.run = next;
        self.due = record + 1;
        true
    }

    /// The next delivery the log allows and its record, left unsettled.
    async fn step<M, E>(&mut self, what: &str) -> (M, usize)
    where
        S: Stream<Item = Result<M, E>> + Unpin,
        M: IncomingMessage + Settle,
        E: Debug,
    {
        let backlog = self.backlog;
        loop {
            let owed = self.owed();
            let limit = if owed == self.from {
                RESUBSCRIBE_TIMEOUT
            } else {
                STEP_TIMEOUT
            };
            let msg: M = expect_within(
                &mut *self.stream,
                limit,
                what,
                &format!("record {owed} of {backlog} must arrive"),
            )
            .await;
            let record = record_of(&msg, what);
            if self.takes(record) {
                return (msg, record);
            }
            let Some(repeat) = self.repeats.iter().position(|&r| r == record) else {
                let due = match self.run {
                    Run::Sought => format!("record {owed}, or an early run after it,"),
                    Run::First { .. } => format!(
                        "record {}, or the log again from record {},",
                        self.due, self.from
                    ),
                    Run::Log => format!("record {owed}"),
                };
                panic!("{what}: record {record} arrived where {due} was due");
            };
            self.repeats.swap_remove(repeat);
            self.ack(msg, what).await;
        }
    }

    /// The first delivery known to be from the position sought: an early run that does not begin
    /// there is read and acknowledged on the way to the start of the log.
    async fn reach_position<M, E>(&mut self, what: &str) -> (M, usize)
    where
        S: Stream<Item = Result<M, E>> + Unpin,
        M: IncomingMessage + Settle,
        E: Debug,
    {
        loop {
            let (msg, record) = self.step(what).await;
            if self.at_position() {
                return (msg, record);
            }
            self.ack(msg, what).await;
        }
    }

    /// Acknowledges a delivery of this log, noting what the log may leave out once it starts over.
    async fn ack<M>(&mut self, msg: M, what: &str)
    where
        M: IncomingMessage + Settle,
    {
        let record = record_of(&msg, what);
        // A record that was not acknowledged has to come again.
        if ack_or_unsupported(msg, what).await {
            self.left_out.insert(record);
        }
    }
}

/// The index of the record a delivery carries.
fn record_of<M: IncomingMessage>(msg: &M, what: &str) -> usize {
    <[u8; 8]>::try_from(msg.payload())
        .ok()
        .and_then(|bytes| usize::try_from(u64::from_be_bytes(bytes)).ok())
        .unwrap_or_else(|| panic!("{what}: a delivery with a payload never published"))
}
