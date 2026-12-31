//! The check of a subscription whose broker counts deliveries itself.

use std::{fmt, pin::pin, time::Duration};

use futures::{Stream, StreamExt};
use tokio::time::timeout;

use super::{ARRIVAL_TIMEOUT, MOVE_TIMEOUT, dashed, settle_ack, unwrap_delivery};
use crate::harness::says_headers;
#[cfg(doc)]
use ruststream_core::CopyPath;
use ruststream_core::{
    Connected, ConnectedBroker, CountsDeliveries, FromFramework, OutgoingMessage, Publisher,
    SendBroker, Settle, Subscriber,
};
use ruststream_runtime::RETRY_COUNT_HEADER;

/// The delay of the delayed retry: long enough that the broker needs a timer for it, and a whole
/// second for the servers that take no less.
const DELAY: Duration = Duration::from_secs(1);

const COUNTED: &[u8] = b"counted";

/// How the check retries a delivery.
#[derive(Debug, Clone, Copy)]
enum Retry {
    Immediate,
    Delayed,
}

/// One after the other, so the count is read past a delay and past the requeue that follows it.
const RETRIES: [Retry; 3] = [Retry::Immediate, Retry::Delayed, Retry::Immediate];

/// What a descriptor that declares [`Counted`](ruststream_core::Counted) promises.
///
/// The broker counts the deliveries of one message itself, through an immediate retry and through a
/// delayed one, so a registration's `max_attempts(..)` holds with nothing on the message.
///
/// The check publishes one message, without headers, to the name the descriptor was built from.
/// Its first delivery must report a
/// [`redelivery_count`](ruststream_core::IncomingMessage::redelivery_count) of `1`, and the count
/// must grow by one after each `nack(true)` and after each
/// [`nack_after`](Settle::nack_after), with a delay the broker needs a timer for.
/// [`supports_nack_after`](Settle::supports_nack_after) must hold: without a delay of the broker's
/// own, the runtime publishes a delayed retry as a copy, and the broker counts a copy from one.
///
/// A value whose [`uncounted`](CountsDeliveries::uncounted) answers `Some(..)` promises no count.
/// A cap on it reads the [`RETRY_COUNT_HEADER`] alone, and the runtime does not override a delay
/// the broker offers. So in such a mode either
/// [`supports_nack_after`](Settle::supports_nack_after) answers `false`, and the runtime publishes
/// the delayed copy, or the delivery that comes back after [`nack_after`](Settle::nack_after)
/// carries the header advanced by one. Where the subscription reads headers
/// ([`CopyPath::READS_HEADERS`] and
/// [`Subscriber::READS_HEADERS`]) and offers a delay, the check asks for it twice and expects `1`,
/// then `2`. A subscription that reads the payload alone is refused under a cap above
/// one, so nothing is checked there.
///
/// A mode that keeps no count and offers no delay of its own gives the check nothing to hold: a
/// green run says nothing about it.
///
/// So the check can be run for every mode of a descriptor and every wrapper around it. A wrapper
/// has to forward the wrapped value's answer: one that answers `None` over a value that keeps no
/// count claims a count its broker does not keep, and fails here.
///
/// Run it with the bare [`Name`](ruststream_core::Name) source too where the connected form's
/// `Subscribe::Copies` is [`Counted`](ruststream_core::Counted).
///
/// `make_source(name)` builds the descriptor that reads what a publish to `name` delivers. The name
/// contains letters, digits and `-` only.
///
/// # Examples
///
/// ```
/// use ruststream::conformance::retry;
/// use ruststream::{Broker, Connected, CountsDeliveries, Publisher, SendBroker};
///
/// // A broker crate passes its production broker, its stream descriptor and its publisher.
/// async fn check<B, Src, Pub>(
///     make_broker: impl Fn() -> B,
///     make_source: impl Fn(&str) -> Src,
///     make_publisher: impl Fn(&Connected<B>) -> Pub,
/// ) where
///     B: SendBroker,
///     Src: CountsDeliveries<Connected<B>> + Send,
///     Pub: Publisher,
/// {
///     retry::counted(make_broker, make_source, make_publisher).await;
/// }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if a reported count is missing or off, a counted subscription
/// has no native delay, the delay of an uncounted mode does not advance the header, a retry is
/// refused, or the message does not come back after one.
pub async fn counted<B, MkBroker, Src, MkSrc, Pub, MkPub>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_publisher: MkPub,
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: CountsDeliveries<Connected<B>> + Send,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let subject = dashed("conformance-counted");
    let source = make_source(&subject);
    let uncounted = source.uncounted().is_some();
    if uncounted && !says_headers::<Connected<B>, Src>() {
        return;
    }

    let connected = make_broker()
        .connect()
        .await
        .expect("broker must connect after synchronous construction");
    let mut subscription = source
        .subscribe(&connected)
        .await
        .expect("subscription source must open against the connected form");
    make_publisher(&connected)
        .send(
            OutgoingMessage::new(&subject, COUNTED),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("counted: publish to the subscription's name failed");

    let mut deliveries = pin!(subscription.stream());
    let first = next(&mut deliveries, "the first delivery", ARRIVAL_TIMEOUT).await;
    if uncounted {
        check_held_delay(&mut deliveries, first).await;
    } else {
        check_count(&mut deliveries, first).await;
    }

    let _closed = connected
        .shutdown()
        .await
        .expect("broker must shut down cleanly");
}

/// The counted promise: the broker's own count grows through every retry.
async fn check_count<S, M, E>(deliveries: &mut S, mut msg: M)
where
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    assert_counted(&msg, 1, "the first delivery");
    assert!(
        msg.supports_nack_after(),
        "counted: supports_nack_after() must hold on a counted subscription; without a delay of \
         the broker's own the runtime publishes a delayed retry as a copy, which the broker counts \
         from one",
    );
    for (delivery, retry) in (2..).zip(RETRIES) {
        let (settled, which, wait) = match retry {
            Retry::Immediate => (
                msg.nack(true).await,
                "the redelivery after nack(true)",
                ARRIVAL_TIMEOUT,
            ),
            Retry::Delayed => (
                msg.nack_after(DELAY).await,
                "the redelivery after nack_after",
                MOVE_TIMEOUT,
            ),
        };
        if let Err(err) = settled {
            let call = match retry {
                Retry::Immediate => "nack(true)",
                Retry::Delayed => "nack_after",
            };
            panic!("counted: {call} failed: {err:?}");
        }
        msg = next(deliveries, which, wait).await;
        assert_counted(&msg, delivery, which);
    }
    settle_ack(msg, "counted").await;
}

/// A mode that keeps no count: a delay the broker keeps itself has to advance the header a cap
/// reads, since the runtime publishes no copy of its own over it.
async fn check_held_delay<S, M, E>(deliveries: &mut S, mut msg: M)
where
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    for (advanced, which) in [
        ("1", "the delivery after nack_after"),
        ("2", "the delivery after a second nack_after"),
    ] {
        if !msg.supports_nack_after() {
            break;
        }
        if let Err(err) = msg.nack_after(DELAY).await {
            panic!("counted: nack_after failed: {err:?}");
        }
        msg = next(deliveries, which, MOVE_TIMEOUT).await;
        let carried = msg.headers().get_str(RETRY_COUNT_HEADER);
        assert!(
            carried == Some(advanced),
            "counted: {RETRY_COUNT_HEADER} on {which} is {carried:?}, expected \
             Some({advanced:?}). In a mode `uncounted()` names, a cap reads that header alone: \
             answer `false` from `supports_nack_after()`, so the runtime publishes the delayed \
             copy, or bring the message back with the header advanced",
        );
    }
    settle_ack(msg, "counted").await;
}

async fn next<S, M, E>(deliveries: &mut S, which: &str, wait: Duration) -> M
where
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let next = timeout(wait, deliveries.next())
        .await
        .unwrap_or_else(|_| panic!("counted: {which} did not arrive within {wait:?}"));
    let ((), msg) = unwrap_delivery(next.map(|item| ((), item)), "counted");
    assert_eq!(
        msg.payload(),
        COUNTED,
        "counted: the subscription received a message the check never published",
    );
    msg
}

fn assert_counted<M: Settle>(msg: &M, expected: u64, which: &str) {
    let count = msg.redelivery_count();
    assert!(
        count == Some(expected),
        "counted: redelivery_count on {which} is {count:?}, expected Some({expected}). A \
         descriptor that declares `Copies = Counted<..>` and answers `None` from `uncounted()` \
         promises that the broker counts every delivery of a message. A value that keeps no count \
         answers `Some(..)`, and a descriptor that wraps another forwards the wrapped value's \
         `uncounted()`",
    );
}
