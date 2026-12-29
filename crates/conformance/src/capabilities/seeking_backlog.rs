//! The seeking suite with a long backlog behind the seek.

use std::{fmt::Debug, num::NonZeroUsize, pin::pin, time::Duration};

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
/// - after it nothing from before the new position arrives, and the record at the position does;
/// - the held delivery, acknowledged or handed back after the seek, does not move the new
///   position (a transport that answers [`AckError::Unsupported`] passes);
/// - where the log is read to its end after a seek, every record from the position arrives;
/// - the broker shuts down after a seek with the backlog unread.
///
/// The first subscription, which is never sought, reads the backlog in publish order. After a seek
/// the records may arrive in any order: a server may repeat what was in flight and lay its replay
/// out of order. A record may arrive up to twice, or three times when the suite held it unsettled
/// across a seek. A record from before the position arrives only as the one extra copy of such a
/// held delivery.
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
    let (mut starts, mut far) = (None, None);
    for due in 0..backlog {
        let what = "seeking_with_backlog: the published backlog";
        let limit = if due == 0 {
            RESUBSCRIBE_TIMEOUT
        } else {
            STEP_TIMEOUT
        };
        let msg: Sub::Message = expect_within(
            &mut stream,
            limit,
            what,
            &format!("record {due} of {backlog} never arrived"),
        )
        .await;
        let record = record_of(&msg, what);
        assert!(
            record == due,
            "{what}: record {record} arrived where {due} was due"
        );
        if record == 0 {
            starts = Some([msg.position(), msg.position(), msg.position()]);
        } else if record == backlog / 2 {
            far = Some(msg.position());
        }
        ack_or_unsupported(msg, LABEL).await;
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
    log.held(held_record);
    log.sought(middle);
    seek(
        &seeker,
        far,
        "seeking_with_backlog: a seek with the first delivery held and the rest of the backlog \
         unread (it must not wait for the subscription to be read)",
    )
    .await;
    let mut last = log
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
    // Two more deliveries, the last of which is held next. A log that came out of order may have
    // nothing left to deliver, and then the last one read is held.
    for what in [
        "seeking_with_backlog: acknowledging the delivery held across the seek (settling the \
         delivery held across the seek must not move the new position)",
        "seeking_with_backlog: after a seek forward",
    ] {
        if log.read_through() {
            break;
        }
        // Settled before the next read: a transport may hand out nothing more until it is.
        ack_or_unsupported(last.0, LABEL).await;
        last = log.step(what).await;
    }

    seek_back_from_middle(&seeker, &mut log, last, back, back_again).await;
}

/// Seeks back with the held delivery handed back and reads the log to its end, then seeks back
/// once more with the last record held. The rest of the backlog stays unread for the shutdown.
async fn seek_back_from_middle<S, K, M, E>(
    seeker: &K,
    log: &mut Log<'_, S>,
    (held, held_record): (M, usize),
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
    sleep(HOLD).await;
    log.held(held_record);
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
        ack_or_unsupported(msg, LABEL).await;
    };

    // The same for an acknowledgement made before anything is read.
    log.held(held_record);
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
    ack_or_unsupported(msg, LABEL).await;
    // The shutdown that follows finds the reader where a second of an unread backlog leaves it.
    sleep(HOLD).await;
}

/// Awaits a seek that must be accepted.
async fn seek<S: Seeker>(seeker: &S, to: S::Position, what: &str) {
    within(seeker.seek(to), what)
        .await
        .unwrap_or_else(|err| panic!("{what}: refused: {err}"));
}

/// Reads a subscription of the backlog, where each record carries its index, and holds it to the
/// rule of a seek to a position: nothing from before the position arrives, but for the one extra
/// copy of a delivery held across the seek; every record from the position on arrives, in any
/// order; a record arrives at most twice, three times when it was held across the seek.
struct Log<'a, S> {
    stream: &'a mut S,
    backlog: usize,
    /// Records that were in flight across a seek.
    held: Vec<usize>,
    /// The record of the position last sought.
    from: usize,
    /// How many times each record has arrived since the last seek.
    seen: Vec<u8>,
}

impl<'a, S> Log<'a, S> {
    fn new(stream: &'a mut S, backlog: usize) -> Self {
        Self {
            stream,
            backlog,
            held: Vec::new(),
            from: 0,
            seen: vec![0; backlog],
        }
    }

    fn held(&mut self, record: usize) {
        self.held.push(record);
    }

    /// A seek to the record `position` is about to be made.
    fn sought(&mut self, position: usize) {
        self.from = position;
        self.seen.fill(0);
    }

    /// The first record from the position that has not arrived.
    fn missing(&self) -> Option<usize> {
        (self.from..self.backlog).find(|&record| self.seen[record] == 0)
    }

    /// Whether every record from the position has arrived.
    fn read_through(&self) -> bool {
        self.missing().is_none()
    }

    /// Counts an arrival of `record`, and panics when the rule does not allow it.
    fn count(&mut self, record: usize, what: &str) {
        let from = self.from;
        let held = self.held.contains(&record);
        let Some(seen) = self.seen.get_mut(record) else {
            panic!("{what}: a delivery with a payload never published");
        };
        *seen += 1;
        if record < from {
            assert!(
                held,
                "{what}: record {record} arrived, from before the position {from}"
            );
            assert!(
                *seen == 1,
                "{what}: record {record} arrived again from before the position {from}: the one \
                 extra copy of a delivery held across a seek had already come"
            );
            return;
        }
        let (most, ordinal) = if held { (3, "fourth") } else { (2, "third") };
        assert!(
            *seen <= most,
            "{what}: record {record} arrived a {ordinal} time, and after a seek it may arrive at \
             most {most} times"
        );
    }

    /// The next delivery and its record, left unsettled.
    async fn step<M, E>(&mut self, what: &str) -> (M, usize)
    where
        S: Stream<Item = Result<M, E>> + Unpin,
        M: IncomingMessage + Settle,
        E: Debug,
    {
        // The first record after a seek may take as long as a new subscription.
        let limit = if self.seen[self.from] == 0 {
            RESUBSCRIBE_TIMEOUT
        } else {
            STEP_TIMEOUT
        };
        let owed = self.missing().unwrap_or(self.backlog);
        let msg: M = expect_within(
            &mut *self.stream,
            limit,
            what,
            &format!("record {owed} of {} never arrived", self.backlog),
        )
        .await;
        let record = record_of(&msg, what);
        self.count(record, what);
        (msg, record)
    }

    /// The delivery of the record at the position sought. What comes before it is acknowledged.
    async fn reach_position<M, E>(&mut self, what: &str) -> (M, usize)
    where
        S: Stream<Item = Result<M, E>> + Unpin,
        M: IncomingMessage + Settle,
        E: Debug,
    {
        loop {
            let (msg, record) = self.step(what).await;
            if record == self.from {
                return (msg, record);
            }
            ack_or_unsupported(msg, what).await;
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
