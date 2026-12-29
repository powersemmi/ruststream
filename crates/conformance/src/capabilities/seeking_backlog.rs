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
/// - the deliveries after it come from the new position, in order, and nothing from before it;
/// - the held delivery, acknowledged or handed back after the seek, does not move the new
///   position (a transport that answers [`AckError::Unsupported`] passes);
/// - the log reads to its end after a seek;
/// - the broker shuts down after a seek with the backlog unread.
///
/// A server that delivers at least once may repeat what was in flight. The suite therefore
/// accepts one more copy of each delivery that was held unacknowledged or handed back, at any
/// place after the seek that follows. Every other delivery has to be the next one of the log: a
/// record the client had fetched but not handed out before the seek is not in flight.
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
    let (start, far) = capture_positions(earlier, &publisher, &subject, backlog).await;

    let mut subscriber = within(
        make_source(&subject).subscribe(&connected),
        "seeking_with_backlog: the second subscribe",
    )
    .await
    .expect("a second subscription to the same subject must open");
    seek_beside_backlog(&mut subscriber, start, far, backlog).await;

    shutdown_within(
        connected,
        "seeking_with_backlog: after a seek with the backlog unread",
    )
    .await;
}

/// Publishes the backlog and reads all of it, returning the positions of the first and of the
/// middle record. The subscription is consumed, so it is gone when this returns: with nothing
/// left unread behind it, the next one owes nothing to how this one is dropped.
async fn capture_positions<Sub, Pub>(
    mut subscriber: Sub,
    publisher: &Pub,
    subject: &str,
    backlog: usize,
) -> (SeekPosition<Sub>, SeekPosition<Sub>)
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
    let (mut start, mut far) = (None, None);
    for record in 0..backlog {
        let msg = log
            .next(record, "seeking_with_backlog: the published backlog")
            .await;
        if record == 0 {
            start = Some(msg.position());
        } else if record == backlog / 2 {
            far = Some(msg.position());
        }
        ack_or_unsupported(msg, LABEL).await;
    }
    start
        .zip(far)
        .expect("a backlog of MIN_BACKLOG has a first and a middle record")
}

/// The three seeks, each made with a delivery held and records unread behind it: forward with an
/// acknowledgement, back with a hand back, and back from the end of the log.
async fn seek_beside_backlog<Sub>(
    subscriber: &mut Sub,
    start: SeekPosition<Sub>,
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
    let held = log
        .next(0, "seeking_with_backlog: the first delivery")
        .await;
    let back = held.position();
    let back_again = held.position();

    sleep(HOLD).await;

    // Forward, with the whole backlog unread. What comes first is read before the held delivery
    // is settled, so a failure here is the seek's and one below the settlement's.
    log.may_repeat(0);
    seek(
        &seeker,
        far,
        "seeking_with_backlog: a seek with the first delivery held and the rest of the backlog \
         unread (it must not wait for the subscription to be read)",
    )
    .await;
    let moved = log
        .next(
            middle,
            "seeking_with_backlog: after a seek forward, where nothing from before the seek may \
             follow it",
        )
        .await;
    ack_or_unsupported(
        held,
        "seeking_with_backlog: the delivery held across a seek",
    )
    .await;
    ack_or_unsupported(moved, LABEL).await;
    let msg = log
        .next(
            middle + 1,
            "seeking_with_backlog: acknowledging the delivery held across the seek (settling the \
             delivery held across the seek must not move the new position)",
        )
        .await;
    ack_or_unsupported(msg, LABEL).await;

    seek_back_from_middle(&seeker, &mut log, back, back_again, middle).await;
}

/// Seeks back with the held delivery handed back and reads the log to its end, then seeks back
/// once more with the last record held. The rest of the backlog stays unread for the shutdown.
async fn seek_back_from_middle<S, K, M, E>(
    seeker: &K,
    log: &mut Log<'_, S>,
    back: K::Position,
    back_again: K::Position,
    middle: usize,
) where
    K: Seeker,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: IncomingMessage + Settle,
    E: Debug,
{
    let backlog = log.backlog;
    // The held delivery is handed back before anything is read, the way a handler seeks, returns
    // and asks for a retry.
    let held = log
        .next(middle + 2, "seeking_with_backlog: after a seek forward")
        .await;
    sleep(HOLD).await;
    log.may_repeat(middle + 2);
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
    for record in 0..backlog - 1 {
        let msg = log
            .next(
                record,
                "seeking_with_backlog: after a seek back with the held delivery handed back \
                 (settling the delivery held across the seek must not move the new position, \
                 and the log must be read to its end after a seek)",
            )
            .await;
        ack_or_unsupported(msg, LABEL).await;
    }
    let held = log
        .next(
            backlog - 1,
            "seeking_with_backlog: the last record, where the log must be read to its end after \
             a seek",
        )
        .await;

    // The same for an acknowledgement made before anything is read.
    log.may_repeat(backlog - 1);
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
    let msg = log
        .next(
            0,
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

/// Reads a subscription of the backlog, where each record carries its index.
struct Log<'a, S> {
    stream: &'a mut S,
    backlog: usize,
    /// Records that may arrive once more: each was in flight across a seek.
    repeats: Vec<usize>,
}

impl<'a, S> Log<'a, S> {
    const fn new(stream: &'a mut S, backlog: usize) -> Self {
        Self {
            stream,
            backlog,
            repeats: Vec::new(),
        }
    }

    fn may_repeat(&mut self, record: usize) {
        self.repeats.push(record);
    }

    /// The delivery of record `due`, the next of the log, left unsettled.
    async fn next<M, E>(&mut self, due: usize, what: &str) -> M
    where
        S: Stream<Item = Result<M, E>> + Unpin,
        M: IncomingMessage + Settle,
        E: Debug,
    {
        let backlog = self.backlog;
        let limit = if due == 0 {
            RESUBSCRIBE_TIMEOUT
        } else {
            STEP_TIMEOUT
        };
        loop {
            let msg: M = expect_within(
                &mut *self.stream,
                limit,
                what,
                &format!("record {due} of {backlog} must arrive"),
            )
            .await;
            let record = <[u8; 8]>::try_from(msg.payload()).map_or_else(
                |_| panic!("{what}: a delivery with a payload never published"),
                u64::from_be_bytes,
            );
            if record == due as u64 {
                return msg;
            }
            let Some(repeat) = self.repeats.iter().position(|&r| r as u64 == record) else {
                panic!("{what}: record {record} arrived where record {due} was due");
            };
            self.repeats.swap_remove(repeat);
            ack_or_unsupported(msg, what).await;
        }
    }
}
