//! Checks of a broker's retry path: where a retry copy goes, how the broker counts the deliveries
//! of one message, and the delivery limit and dead-letter destination a broker applies itself.
//!
//! A registration retries a delivery in one of three ways, and the subscription descriptor's
//! [`Copies`](ruststream_core::SubscriptionSource::Copies) says which. Each has its check here, and
//! so does a broker's promise to count deliveries itself:
//!
//! * [`AddressedCopies`](ruststream_core::AddressedCopies): the runtime publishes a `retry_after` copy to the
//!   address the descriptor reports. [`redelivery_address`] holds the broker to that address, and
//!   along the way to the count every delivery reports through
//!   [`redelivery_count`](ruststream_core::IncomingMessage::redelivery_count). Run it with the broker's own
//!   descriptor, and a second time with the bare [`Name`](ruststream_core::Name) source where the connected
//!   form declares `Subscribe::Copies = AddressedCopies`: that is how `#[subscriber("orders")]`
//!   retries.
//! * [`BrokerMoves`]: the broker applies the registration's `max_retries(..)` and
//!   `dead_letter(..)` itself. [`broker_moves`] declares both, requeues a message until no retry is
//!   left and expects it in the dead-letter destination, and holds the broker to refusing a
//!   declaration it cannot map and to honouring a dead letter declared alone.
//! * [`NamedCopies`](ruststream_core::NamedCopies): the mount site names the destination, so the broker has
//!   no address to answer for and nothing here to run.
//! * [`Counted`](ruststream_core::Counted) over either of the first and the third: the broker counts
//!   the deliveries of the subscription. [`counted()`] holds it to that count.
//!
//! # Examples
//!
//! ```no_run
//! # async fn run() {
//! use ruststream::Name;
//! use ruststream::conformance::retry;
//! use ruststream::memory::{MemoryBroker, MemorySource};
//!
//! // The broker's own descriptor, then the bare name the attribute form subscribes with.
//! retry::redelivery_address(
//!     MemoryBroker::new,
//!     |name| MemorySource::new(name),
//!     |connected| connected.publisher(),
//! )
//! .await;
//! retry::redelivery_address(
//!     MemoryBroker::new,
//!     |name| Name::new(name.to_owned()),
//!     |connected| connected.publisher(),
//! )
//! .await;
//! # }
//! ```

use std::{fmt, time::Duration};

use futures::{Stream, StreamExt, stream};
use tokio::time::{Instant, timeout, timeout_at};

use super::harness::{on_foreign_runtime, says_headers};
use super::helpers::unique_subject;
use ruststream_core::{
    AckError, BrokerMoves, Connected, ConnectedBroker, CopyPath, EnvelopeKind, FromFramework,
    HeaderMap, OutgoingMessage, PayloadForm, Publisher, RedeliveryAddressed, RetryDeclaration,
    SendBroker, Settle, Subscriber, SubscriptionSource,
};
use ruststream_runtime::RETRY_COUNT_HEADER;

mod counted;

pub use counted::counted;

/// How long a delivery the check expects may take, live included.
const ARRIVAL_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the check waits for a broker-moved redelivery or dead-letter move: a server that
/// moves a message runs its own timers, and they are coarser than a publish.
const MOVE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long nothing has to arrive for "nothing more arrives" to hold.
const QUIET: Duration = Duration::from_millis(500);
/// How many deliveries past the expected ones a quiet window reads before it gives up: a broker
/// that redelivers without end fails instead of hanging the check.
const EXTRA_DELIVERIES: usize = 8;
/// The requeues [`redelivery_address`] counts the deliveries of the copy across.
const REQUEUES: u64 = 2;

/// A header of the check's own on the copy, beside the retry count, both of which the copy must
/// carry through the broker unchanged.
const COPY_HEADER: &str = "x-conformance-copy";
const COPY_HEADER_VALUE: &[u8] = b"retry";
/// What the runtime writes on the first copy of a delivery.
const FIRST_COPY_COUNT: &str = "1";
/// [`FIRST_COPY_COUNT`] as a number: the retries the first copy stands for.
const FIRST_COPY_RETRIES: u64 = 1;

const CONTROL: &[u8] = b"control";
const COPY: &[u8] = b"copy";
const POISON: &[u8] = b"poison";

/// The delay a retry asks for under a dead letter declared alone: long enough to need a timer.
const LONE_DELAY: Duration = Duration::from_millis(200);

/// What a descriptor that addresses its own retry copies promises.
///
/// A copy published to the address it reports reaches the subscription that reported it, once per
/// group, with its headers where the publisher's envelope has any.
///
/// The runtime publishes a `retry_after` copy exactly like this, so an address that reaches
/// nothing loses every delayed message. Only a descriptor declaring
/// [`AddressedCopies`](ruststream_core::AddressedCopies) has one; a
/// [`NamedCopies`](ruststream_core::NamedCopies) descriptor takes its destination from the mount site and
/// has nothing to check here.
///
/// The check opens two subscriptions from the one descriptor, the way two replicas of a service
/// read one subscription (a transport that refuses the second, such as a socket the first one
/// bound, is checked with the one), and publishes two messages through one publisher. The copy
/// goes first, to the reported address, from a current-thread runtime on a thread of its own that
/// stops right after: that is where a handler on dedicated threads publishes it from, and the
/// retry publisher's first use may be that one. It carries a [`RETRY_COUNT_HEADER`] of `1` and a
/// header of the check's own. A control message follows from the suite's runtime, to the subject
/// the descriptor was built from (the same promise [`lifecycle`](super::harness::lifecycle)
/// holds). The copy must then:
///
/// * reach the subscriptions, and reach each at most once;
/// * reach as many of the two as the control message did: exactly one where the two share their
///   deliveries (a queue, a consumer group), each of them where the transport hands every
///   subscription everything;
/// * arrive with both headers byte for byte.
///
/// The check asks the publisher
/// [`carries_headers`](ruststream_core::Publisher::carries_headers) for the reported address, as
/// the runtime does. Where the answer is no, the copy goes as payload alone, has to arrive that
/// way, and no delivery of it may carry a [`RETRY_COUNT_HEADER`]. A publisher whose envelope has
/// no headers says so: with a [`Bare`](ruststream_core::Bare) payload form, which answers for
/// every destination, or with `carries_headers` for the names it sends bare. A descriptor whose
/// [`Copies`](SubscriptionSource::Copies) is [`Bare`](ruststream_core::Bare) reads the payload
/// alone, and so does one whose subscriber answers `false` in
/// [`Subscriber::READS_HEADERS`]: their deliveries owe
/// no header whatever the publisher writes, and may not carry the count either.
///
/// The copy is then requeued twice with `nack(true)`. Each redelivery keeps both headers, and where
/// the delivery reports a [`redelivery_count`](ruststream_core::IncomingMessage::redelivery_count),
/// it continues the count the copy's header carries and grows by one on each redelivery: a broker
/// that delays natively ([`supports_nack_after`](Settle::supports_nack_after)) counts the copy as a
/// new message and answers `1`, and a broker that leaves the delay to the runtime answers one more
/// than the header holds, so a cap never meets a count that restarts on a copy (a copy sent or read
/// as payload alone holds nothing and counts from one). A [`Counted`](ruststream_core::Counted)
/// descriptor is not held to a count here: a mode it names uncounted may report one that starts
/// over on a copy, which a cap never reads, and [`counted()`] checks the count of the others.
/// `None` is the honest answer of a transport that counts nothing, and a requeue the transport
/// reports as [`AckError::Unsupported`] ends the cycle.
///
/// Run it with the broker's own descriptor, and again with the bare [`Name`](ruststream_core::Name) source
/// where the connected form's `Subscribe::Copies` is [`AddressedCopies`](ruststream_core::AddressedCopies):
/// that answer makes the name the address of every `#[subscriber("orders")]` registration, and
/// only a publish to it proves the claim. The `Name` call compiles only where the broker made
/// that claim.
///
/// `make_source(subject)` builds the descriptor that reads what a publish to `subject` delivers,
/// as for [`lifecycle`](super::harness::lifecycle). The copy moves to the other runtime's thread
/// with the publisher, so the publisher is `'static`.
///
/// # Examples
///
/// ```no_run
/// # async fn run() {
/// use ruststream::Name;
/// use ruststream::conformance::harness;
/// use ruststream::memory::{MemoryBroker, MemorySource};
///
/// harness::redelivery_address(
///     MemoryBroker::new,
///     |name| MemorySource::new(name),
///     |connected| connected.publisher(),
/// )
/// .await;
/// // The in-memory broker addresses a bare name too.
/// harness::redelivery_address(
///     MemoryBroker::new,
///     |name| Name::new(name.to_owned()),
///     |connected| connected.publisher(),
/// )
/// .await;
/// # }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if the publisher refuses the copy, declares a
/// [`Bare`](ruststream_core::Bare) payload form and claims headers for a name, or if the copy does
/// not reach the subscription, reaches a group more than once, loses a header (or gains a retry
/// count where it was sent or is read without headers) on any delivery, or the delivery count does
/// not grow by one per requeue.
pub async fn redelivery_address<B, MkBroker, Src, MkSrc, Pub, MkPub>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_publisher: MkPub,
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: RedeliveryAddressed<Connected<B>> + SubscriptionSource<Connected<B>> + Clone + Send + Sync,
    Src::Subscriber: Send,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher + 'static,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let subject = unique_subject("conformance.redelivery");

    let connected = make_broker()
        .connect()
        .await
        .expect("broker must connect after synchronous construction");

    let source = make_source(&subject);
    let address = source
        .redelivery_address(&connected)
        .await
        .expect("reporting a redelivery address must not fail against a live connection");
    let mut first = source
        .clone()
        .subscribe(&connected)
        .await
        .expect("subscription source must open against the connected form");
    // A transport may refuse a second reader of one subscription (a bound socket is read by the
    // subscription that bound it); it has no group to hold to "exactly one", and the one reader
    // is checked alone.
    let mut second = source.subscribe(&connected).await.ok();
    let publisher = make_publisher(&connected);

    let framed = copy_is_framed(&publisher, &[address.as_str(), &subject]);
    let mut headers = HeaderMap::new();
    if framed {
        headers.insert(COPY_HEADER, COPY_HEADER_VALUE);
        headers.insert(RETRY_COUNT_HEADER, FIRST_COPY_COUNT);
    }
    // Published from a runtime that stops before the copy is read, the way a handler on a
    // dedicated thread publishes a retry copy, and as the publisher's first use: the runtime pairs
    // a retry publisher per registration, and a handler thread may be the first to send on it.
    let destination = address.as_str().to_owned();
    let (publisher, sent) = on_foreign_runtime(async move || {
        let sent = publisher
            .send(
                OutgoingMessage::new(&destination, COPY).with_headers(headers),
                None,
                FromFramework::__VALUE,
            )
            .await
            .map_err(|err| err.to_string());
        (publisher, sent)
    })
    .await;
    // Failed here rather than on the other thread, so the check's own panic names the reason.
    if let Err(err) = sent {
        refused_copy(address.as_str(), framed, &err);
    }
    // Then the control message from the suite's runtime, through the same publisher: what the
    // first publish attached must not have died with the runtime that made it.
    publisher
        .send(
            OutgoingMessage::new(&subject, CONTROL),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect(
            "redelivery_address: publishing the control message to the descriptor's subject after \
             the retry copy failed",
        );

    let second = second.as_mut().map_or_else(
        || stream::pending().right_stream(),
        |second| second.stream().map(|item| (1_usize, item)).left_stream(),
    );
    let mut readers = std::pin::pin!(stream::select(
        first.stream().map(|item| (0_usize, item)),
        second,
    ));
    let reads_back = framed && says_headers::<Connected<B>, Src>();
    let mut seen = Seen::new(reads_back);
    let deadline = Instant::now() + ARRIVAL_TIMEOUT;
    while seen.control_total() == 0 || seen.copy_total() == 0 {
        let Ok(next) = timeout_at(deadline, readers.next()).await else {
            panic!(
                "redelivery_address: {} within {ARRIVAL_TIMEOUT:?}; a copy published to the \
                 reported address {address} must reach the subscription that reported it",
                seen.missing(),
            );
        };
        let (reader, msg) = unwrap_delivery(next, "redelivery_address");
        seen.take(reader, msg, address.as_str()).await;
    }
    for _ in 0..EXTRA_DELIVERIES {
        match timeout(QUIET, readers.next()).await {
            Err(_) => break,
            Ok(next) => {
                let (reader, msg) = unwrap_delivery(next, "redelivery_address");
                seen.take(reader, msg, address.as_str()).await;
            }
        }
    }
    seen.assert_once_per_group(address.as_str());

    let (_, copy) = seen
        .held
        .take()
        .expect("the loop above stops only once a copy arrived");
    let count = if <Src::Copies as CopyPath>::COUNTS {
        // Only the descriptor's value says whether a cap reads its count, and this check is not
        // told: `counted` asks it.
        CopyCount::Unchecked
    } else if reads_back {
        CopyCount::ContinuesHeader
    } else {
        CopyCount::FromOne
    };
    count_across_requeues(copy, &mut readers, reads_back, count).await;

    let _closed = connected
        .shutdown()
        .await
        .expect("broker must shut down cleanly");
}

/// Whether the retry copy leaves with headers: the publisher's answer for the reported address,
/// the first of `names`. A [`Bare`](ruststream_core::Bare) form is certain for every
/// destination, so it may not claim headers for any of them.
fn copy_is_framed<Pub: Publisher>(publisher: &Pub, names: &[&str]) -> bool {
    if !<<Pub::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS
        && let Some(name) = names.iter().find(|name| publisher.carries_headers(name))
    {
        panic!(
            "redelivery_address: the publisher declares `type Payload = Bare<..>`, which is \
             certain for every destination, yet carries_headers({name:?}) answers true; a \
             publisher that picks the envelope by name declares `Lend` or `Take`"
        );
    }
    publisher.carries_headers(names[0])
}

/// Fails the check for a copy the publisher refused.
fn refused_copy(address: &str, framed: bool, err: &str) -> ! {
    assert!(
        framed,
        "redelivery_address: publishing the retry copy to the reported address {address} as \
         payload alone failed: {err}"
    );
    panic!(
        "redelivery_address: publishing the retry copy to the reported address {address} \
         failed: {err}; a publisher whose envelope has no headers declares \
         `type Payload = Bare<..>`, or answers false from `carries_headers` for that name"
    );
}

/// What the two subscriptions of [`redelivery_address`] received.
struct Seen<M> {
    /// Whether the copy was sent with headers and the subscription reads them.
    reads_back: bool,
    control: [u32; 2],
    copies: [u32; 2],
    /// The first copy, kept unsettled for the requeue cycle.
    held: Option<(usize, M)>,
}

impl<M: Settle> Seen<M> {
    fn new(reads_back: bool) -> Self {
        Self {
            reads_back,
            control: [0; 2],
            copies: [0; 2],
            held: None,
        }
    }

    fn control_total(&self) -> u32 {
        self.control.iter().sum()
    }

    fn copy_total(&self) -> u32 {
        self.copies.iter().sum()
    }

    fn missing(&self) -> &'static str {
        match (self.control_total(), self.copy_total()) {
            (0, 0) => "neither the control message nor the copy arrived",
            (0, _) => "the control message published to the descriptor's subject never arrived",
            _ => "the copy never arrived",
        }
    }

    async fn take(&mut self, reader: usize, msg: M, address: &str) {
        if msg.payload() == CONTROL {
            self.control[reader] += 1;
            settle_ack(msg, "redelivery_address control").await;
            return;
        }
        assert_eq!(
            msg.payload(),
            COPY,
            "redelivery_address: a subscription received a message the check never published",
        );
        self.copies[reader] += 1;
        assert_copy_headers(
            &msg,
            self.reads_back,
            &format!("the copy published to {address}"),
        );
        if self.held.is_none() {
            self.held = Some((reader, msg));
        } else {
            settle_ack(msg, "redelivery_address copy").await;
        }
    }

    fn assert_once_per_group(&self, address: &str) {
        for reader in 0..2 {
            assert!(
                self.control[reader] <= 1 && self.copies[reader] <= 1,
                "redelivery_address: one subscription received the control message {} and the \
                 copy {} times; each is published once",
                self.control[reader],
                self.copies[reader],
            );
        }
        assert_eq!(
            self.copy_total(),
            self.control_total(),
            "redelivery_address: the copy published to {address} reached {} of two subscriptions \
             of one descriptor where a publish to its subject reached {}; exactly one consumer of \
             a group gets a retry copy, as it gets any delivery",
            self.copy_total(),
            self.control_total(),
        );
    }
}

/// What a reported delivery count of the copy is held to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyCount {
    /// Nothing: the descriptor is counted, and the check of its count is [`counted()`].
    Unchecked,
    /// The count the copy's header carries goes on, unless the broker keeps delays itself.
    ContinuesHeader,
    /// The copy was sent or is read as payload alone, so it holds no count to continue.
    FromOne,
}

/// Requeues `msg` [`REQUEUES`] times, reading each redelivery back from `readers`, and holds a
/// reported delivery count to one more per delivery.
async fn count_across_requeues<S, M, E>(
    mut msg: M,
    readers: &mut S,
    reads_back: bool,
    count: CopyCount,
) where
    S: Stream<Item = (usize, Result<M, E>)> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    // A broker that holds a delay back itself is never handed the runtime's copies, so a copy it
    // is given is a new message to it. A broker that leaves the delay to the runtime is handed the
    // copies, and its count continues the one the copy's header carries; a count that restarts at
    // one would never reach a registration's `max_retries`.
    let first = if count == CopyCount::ContinuesHeader && !msg.supports_nack_after() {
        1 + FIRST_COPY_RETRIES
    } else {
        1
    };
    if count != CopyCount::Unchecked {
        assert_count(&msg, first, "the copy's first delivery");
    }
    for delivery in first + 1..=first + REQUEUES {
        match msg.nack(true).await {
            Ok(()) => {}
            // A transport with no requeue has no redelivery to count.
            Err(AckError::Unsupported) => return,
            Err(other) => panic!(
                "redelivery_address: nack(requeue = true) must succeed or be unsupported, got: \
                 {other:?}"
            ),
        }
        let again = next_copy(readers).await;
        assert_copy_headers(&again, reads_back, "the copy redelivered after nack(true)");
        if count != CopyCount::Unchecked {
            assert_count(&again, delivery, "a redelivery after nack(true)");
        }
        msg = again;
    }
    settle_ack(msg, "redelivery_address requeued copy").await;
}

/// The next delivery of the copy after a requeue.
///
/// A transport that commits a position rather than single messages may deliver the settled control
/// message again while it rewinds to the requeued copy before it: that is its at-least-once
/// answer, so such a delivery is settled and passed over. A deadline bounds the whole wait.
async fn next_copy<S, M, E>(readers: &mut S) -> M
where
    S: Stream<Item = (usize, Result<M, E>)> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let deadline = Instant::now() + ARRIVAL_TIMEOUT;
    for _ in 0..EXTRA_DELIVERIES {
        let next = timeout_at(deadline, readers.next())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "redelivery_address: a copy requeued with nack(true) did not come back within \
                     {ARRIVAL_TIMEOUT:?}; Ok from a requeue promises a redelivery",
                )
            });
        let (_, again) = unwrap_delivery(next, "redelivery_address requeue");
        if again.payload() == CONTROL {
            settle_ack(again, "redelivery_address control redelivered").await;
            continue;
        }
        assert_eq!(
            again.payload(),
            COPY,
            "redelivery_address: nack(true) must redeliver the requeued copy",
        );
        return again;
    }
    panic!(
        "redelivery_address: {EXTRA_DELIVERIES} deliveries of the control message arrived and \
         none of the requeued copy"
    );
}

/// A delivery of the copy carries both headers it was published with. A requeue must keep them
/// too: where a transport reports no delivery count, the retry count header is all the runtime
/// counts attempts with. A copy sent or read as payload alone must not come back with that count.
fn assert_copy_headers<M: Settle>(msg: &M, reads_back: bool, which: &str) {
    if !reads_back {
        assert!(
            msg.headers().get(RETRY_COUNT_HEADER).is_none(),
            "redelivery_address: {which} was sent or is read as payload alone and came back with \
             {RETRY_COUNT_HEADER}; an envelope without headers carries no count",
        );
        return;
    }
    assert_eq!(
        msg.headers().get(COPY_HEADER),
        Some(COPY_HEADER_VALUE),
        "redelivery_address: {which} lost the header {COPY_HEADER}; a retry copy carries the \
         headers the handler saw",
    );
    assert_eq!(
        msg.headers().get_str(RETRY_COUNT_HEADER),
        Some(FIRST_COPY_COUNT),
        "redelivery_address: {which} lost {RETRY_COUNT_HEADER}; the runtime counts a \
         registration's attempts with it",
    );
}

/// Where a delivery reports how often it was delivered, it is `expected`.
fn assert_count<M: Settle>(msg: &M, expected: u64, which: &str) {
    if let Some(count) = msg.redelivery_count() {
        assert_eq!(
            count, expected,
            "redelivery_count on {which} must be {expected}: it counts the deliveries of one \
             message, the first one included, and a registration's max_retries is spent against \
             it",
        );
    }
}

/// What a broker that moves a spent delivery itself promises: the cap and the dead-letter
/// destination a registration declares are applied, and a declaration it cannot apply is refused
/// at startup.
///
/// On a [`BrokerMoves`] descriptor nothing in the service counts attempts or publishes a copy:
/// the registration's `max_retries(..)` and `dead_letter(..)` reach the descriptor, and the broker
/// alone keeps the message from circling forever. The check declares `retries` and a
/// dead-letter destination the way the runtime does
/// ([`declare_retry`](SubscriptionSource::declare_retry), then
/// [`declare_retry_on`](SubscriptionSource::declare_retry_on), then `subscribe`), publishes one
/// message and requeues every delivery of it with `nack(true)`. It expects exactly `retries + 1`
/// deliveries on the subscription, then the message in the dead-letter destination, once, and
/// nowhere after that. `retries` may be zero. Where a delivery reports a
/// [`redelivery_count`](ruststream_core::IncomingMessage::redelivery_count) it is the delivery's number, from `1`.
/// A requeue the transport reports as [`AckError::Unsupported`] ends the cycle: such a transport
/// redelivers nothing to count.
///
/// A native dead-letter policy needs the cap and the destination together, so the check also
/// declares a cap alone and expects the broker to refuse it at startup, from `declare_retry_on` or
/// from `subscribe`: a cap that opens a subscription is honoured nowhere, and a service counting on
/// it loses the messages it thinks are capped.
///
/// A dead letter declared alone is a whole declaration: it allows no retry. A broker may refuse it
/// at startup. One that opens the subscription moves the message after its first failure, which the
/// check holds it to twice: with `nack(true)`, and with `nack_after` where the delivery takes a
/// delay.
///
/// `make_source(name)` builds the descriptor that reads what a publish to `name` delivers, creating
/// whatever the broker needs for that. The check calls it for the dead-letter destination too,
/// before it declares the cap, so the destination exists and is read from the start. Pass `retries`
/// within what the broker accepts (a Pub/Sub dead-letter policy takes 5 to 100 deliveries, so 4 to
/// 99 retries). The names the check makes contain letters, digits and `-` only, which every
/// broker's queue, topic and subject grammar admits.
///
/// Run it with the broker's descriptor, and with the bare [`Name`](ruststream_core::Name) source where the
/// connected form's `Subscribe::Copies` is [`BrokerMoves`]: the name then carries the declaration
/// through `Subscribe::declare_retry`.
///
/// # Examples
///
/// ```
///
/// use ruststream::conformance::retry;
/// use ruststream::{Broker, BrokerMoves, Connected, Publisher, SendBroker, SubscriptionSource};
///
/// // A broker crate passes its production broker, its queue descriptor and its publisher.
/// async fn check<B, Src, Pub>(
///     make_broker: impl Fn() -> B,
///     make_source: impl Fn(&str) -> Src,
///     make_publisher: impl Fn(&Connected<B>) -> Pub,
/// ) where
///     B: SendBroker,
///     Src: SubscriptionSource<Connected<B>, Copies = BrokerMoves> + Send,
///     Pub: Publisher,
/// {
///     let retries: u32 = 1;
///     retry::broker_moves(make_broker, make_source, make_publisher, retries).await;
/// }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if a cap alone opens a subscription, the full declaration is
/// refused, the message is delivered more or fewer than `retries + 1` times, it does not reach the
/// dead-letter destination or reaches it more than once, a reported delivery count is off, or a
/// message under a dead letter declared alone comes back to its subscription.
pub async fn broker_moves<B, MkBroker, Src, MkSrc, Pub, MkPub>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_publisher: MkPub,
    retries: u32,
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: SubscriptionSource<Connected<B>, Copies = BrokerMoves> + Send,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let connected = make_broker()
        .connect()
        .await
        .expect("broker must connect after synchronous construction");
    let cap_alone = RetryDeclaration::new().with_max_retries(retries);
    let source = make_source(&dashed("conformance-half")).declare_retry(&cap_alone);
    refuses_at_startup(source, &connected, &cap_alone).await;
    let _closed = connected
        .shutdown()
        .await
        .expect("broker must shut down cleanly");

    let connected = make_broker()
        .connect()
        .await
        .expect("broker must connect after synchronous construction");
    let subject = dashed("conformance-moves");
    let dead = dashed("conformance-dead");
    let mut dead_letters = make_source(&dead)
        .subscribe(&connected)
        .await
        .expect("the dead-letter destination must open as a subscription of its own");
    let declared = RetryDeclaration::new()
        .with_max_retries(retries)
        .with_dead_letter(dead.clone());
    let source = make_source(&subject).declare_retry(&declared);
    source
        .declare_retry_on(&connected, &declared)
        .unwrap_or_else(|err| {
            panic!(
                "broker_moves: a declaration of max_retries({retries}) and dead_letter({dead:?}) \
                 was refused: {err}"
            )
        });
    let mut subscription = source.subscribe(&connected).await.unwrap_or_else(|err| {
        panic!(
            "broker_moves: the subscription declaring max_retries({retries}) and \
             dead_letter({dead:?}) did not open: {err:?}"
        )
    });
    make_publisher(&connected)
        .send(
            OutgoingMessage::new(&subject, POISON),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("broker_moves: publish to the subscription's name failed");

    // Both are read at once: a broker or client that moves a message on its next receive needs
    // the subscription read while the dead-letter destination is awaited.
    let mut deliveries = std::pin::pin!(stream::select(
        subscription
            .stream()
            .map(|item| (Place::Subscription, item)),
        dead_letters.stream().map(|item| (Place::DeadLetter, item)),
    ));
    moves_at_the_cap(&mut deliveries, retries).await;

    let _closed = connected
        .shutdown()
        .await
        .expect("broker must shut down cleanly");

    for failure in [Failure::Requeued, Failure::Delayed] {
        a_lone_dead_letter_moves(&make_broker, &make_source, &make_publisher, failure).await;
    }
}

/// How the first delivery fails under a dead letter declared alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    Requeued,
    Delayed,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Requeued => "nack(true)",
            Self::Delayed => "nack_after",
        })
    }
}

/// A broker that opens a subscription under a dead letter alone moves the message after its first
/// failure; refusing the declaration at startup is an answer too.
async fn a_lone_dead_letter_moves<B, MkBroker, Src, MkSrc, Pub, MkPub>(
    make_broker: &MkBroker,
    make_source: &MkSrc,
    make_publisher: &MkPub,
    failure: Failure,
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: SubscriptionSource<Connected<B>, Copies = BrokerMoves> + Send,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let connected = make_broker()
        .connect()
        .await
        .expect("broker must connect after synchronous construction");
    let subject = dashed("conformance-lone");
    let dead = dashed("conformance-lone-dead");
    let mut dead_letters = make_source(&dead)
        .subscribe(&connected)
        .await
        .expect("the dead-letter destination must open as a subscription of its own");
    let declared = RetryDeclaration::new().with_dead_letter(dead.clone());
    let source = make_source(&subject).declare_retry(&declared);
    let opened = match source.declare_retry_on(&connected, &declared) {
        Ok(()) => source.subscribe(&connected).await.ok(),
        Err(_) => None,
    };
    if let Some(mut subscription) = opened {
        make_publisher(&connected)
            .send(
                OutgoingMessage::new(&subject, POISON),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("broker_moves: publish to the subscription's name failed");
        let mut deliveries = std::pin::pin!(stream::select(
            subscription
                .stream()
                .map(|item| (Place::Subscription, item)),
            dead_letters.stream().map(|item| (Place::DeadLetter, item)),
        ));
        moves_after_the_first_failure(&mut deliveries, failure).await;
    }
    let _closed = connected
        .shutdown()
        .await
        .expect("broker must shut down cleanly");
}

/// Fails the first delivery the way `failure` says and expects the message in the dead-letter
/// destination once, and nothing after it.
async fn moves_after_the_first_failure<S, M, E>(deliveries: &mut S, failure: Failure)
where
    S: Stream<Item = (Place, Result<M, E>)> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let (place, msg) = next_move(deliveries, "a delivery of the message").await;
    assert_eq!(
        place,
        Place::Subscription,
        "broker_moves: the message reached the dead-letter destination before it was delivered",
    );
    assert_eq!(msg.payload(), POISON, "broker_moves: an unexpected message");
    let failed = match failure {
        Failure::Requeued => msg.nack(true).await,
        Failure::Delayed if msg.supports_nack_after() => msg.nack_after(LONE_DELAY).await,
        // On a `BrokerMoves` descriptor the runtime requeues such a delivery at once, which the
        // first pass has checked.
        Failure::Delayed => {
            settle_ack(msg, "broker_moves delivery without a delay").await;
            return;
        }
    };
    match failed {
        Ok(()) => {}
        Err(AckError::Unsupported) => return,
        Err(other) => panic!(
            "broker_moves: {failure} under a dead letter declared alone must succeed or be \
             unsupported, got: {other:?}"
        ),
    }
    let (place, moved) = next_move(deliveries, "the dead-lettered message").await;
    assert_eq!(
        place,
        Place::DeadLetter,
        "broker_moves: a dead letter declared alone allows no retry, and the message came back to \
         the subscription after {failure}",
    );
    dead_lettered_once(deliveries, moved).await;
}

/// A declaration the broker cannot map fails the registration at startup: from
/// `declare_retry_on`, or from `subscribe`.
async fn refuses_at_startup<C, Src>(source: Src, connected: &C, half: &RetryDeclaration)
where
    C: ConnectedBroker,
    Src: SubscriptionSource<C> + Send,
{
    if source.declare_retry_on(connected, half).is_err() {
        return;
    }
    let opened = source.subscribe(connected).await;
    assert!(
        opened.is_err(),
        "broker_moves: a registration declaring max_retries(..) with no dead_letter(..) opened \
         its subscription; a broker that moves spent deliveries itself maps the cap and the \
         destination together, and refuses a declaration it cannot map at startup instead of \
         ignoring it",
    );
}

/// Requeues every delivery until no retry is left, then expects the message in the dead-letter
/// destination once, and nothing after it.
async fn moves_at_the_cap<S, M, E>(deliveries: &mut S, retries: u32)
where
    S: Stream<Item = (Place, Result<M, E>)> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let last = u64::from(retries) + 1;
    for delivery in 1..=last {
        let (place, msg) = next_move(deliveries, "a delivery of the message").await;
        assert_eq!(
            place,
            Place::Subscription,
            "broker_moves: the message reached the dead-letter destination after {} deliveries; \
             the registration declared max_retries({retries})",
            delivery - 1,
        );
        assert_eq!(msg.payload(), POISON, "broker_moves: an unexpected message");
        assert_count(
            &msg,
            delivery,
            "a delivery the broker counts against the cap",
        );
        match msg.nack(true).await {
            Ok(()) => {}
            // A transport with no requeue redelivers nothing, so it has no attempt to count.
            Err(AckError::Unsupported) => return,
            Err(other) => panic!(
                "broker_moves: nack(requeue = true) on delivery {delivery} of \
                 max_retries({retries}) must succeed or be unsupported, got: {other:?}"
            ),
        }
    }
    let (place, moved) = next_move(deliveries, "the dead-lettered message").await;
    assert_eq!(
        place,
        Place::DeadLetter,
        "broker_moves: the message was delivered {} times; the registration declared \
         max_retries({retries}), after which it goes to the dead-letter destination",
        last + 1,
    );
    dead_lettered_once(deliveries, moved).await;
}

/// The dead letter is the published message, and nothing arrives after it.
async fn dead_lettered_once<S, M, E>(deliveries: &mut S, moved: M)
where
    S: Stream<Item = (Place, Result<M, E>)> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    assert_eq!(
        moved.payload(),
        POISON,
        "broker_moves: the dead-letter destination received a message the check never published",
    );
    settle_ack(moved, "broker_moves dead letter").await;
    if let Ok(next) = timeout(QUIET, deliveries.next()).await {
        let (place, _) = unwrap_delivery(next, "broker_moves");
        panic!(
            "broker_moves: after the message reached the dead-letter destination it arrived again \
             on {place}; a spent message is moved once and delivered nowhere else"
        );
    }
}

/// Where [`broker_moves`] read a delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Subscription,
    DeadLetter,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Subscription => "the subscription",
            Self::DeadLetter => "the dead-letter destination",
        })
    }
}

async fn next_move<S, M, E>(deliveries: &mut S, what: &str) -> (Place, M)
where
    S: Stream<Item = (Place, Result<M, E>)> + Unpin,
    E: fmt::Debug,
{
    let next = timeout(MOVE_TIMEOUT, deliveries.next())
        .await
        .unwrap_or_else(|_| panic!("broker_moves: {what} did not arrive within {MOVE_TIMEOUT:?}"));
    unwrap_delivery(next, "broker_moves")
}

fn unwrap_delivery<Tag, M, E: fmt::Debug>(
    next: Option<(Tag, Result<M, E>)>,
    label: &str,
) -> (Tag, M) {
    let (tag, item) = next.unwrap_or_else(|| panic!("{label}: a subscription stream ended"));
    let msg =
        item.unwrap_or_else(|err| panic!("{label}: a subscription yielded an error: {err:?}"));
    (tag, msg)
}

/// A name built like [`unique_subject`] with `-` where it puts `.`, because the dead-letter
/// destination is named by the check and some queue grammars (SQS) refuse a dot.
fn dashed(prefix: &str) -> String {
    unique_subject(prefix).replace('.', "-")
}

/// Acknowledges `msg`, accepting a transport that cannot acknowledge.
async fn settle_ack<M: Settle>(msg: M, label: &str) {
    match msg.ack().await {
        Ok(()) | Err(AckError::Unsupported) => {}
        Err(other) => panic!("{label}: ack must succeed or be unsupported, got: {other:?}"),
    }
}

#[cfg(test)]
mod tests;
