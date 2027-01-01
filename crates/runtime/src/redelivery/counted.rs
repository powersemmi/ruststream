//! Whether a registration that declares `max_attempts(..)` above one has something that counts
//! its deliveries. The types the mount site names decide it at compile time: the
//! envelope of the publisher its retry copies leave through, and the subscription's copy path.
//! What only a value knows, the publisher's envelope by name and the subscription's mode, is
//! asked when the subscription opens, and each copy is fitted to the envelope it leaves in.

use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU32;

use ruststream_core::diag::warn;
use thiserror::Error;

use crate::copied::{CopiedName, diagnostic_name};
use crate::dispatch::RETRY_COUNT_HEADER;
use crate::{
    AddressedCopies, Bare, Broker, BrokerMoves, Connected, CopyPath, Counted, CountsDeliveries,
    DefaultPublish, EnvelopeKind, HeaderSet, Headered, NamedCopies, PayloadForm, PayloadOnly,
    PublishPolicy, Publisher, RetryDeclaration, Subscriber,
};

/// The mount site named no publisher for the copies, so they leave through the broker's default.
/// Machinery; never named directly.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct DefaultCopies;

/// The mount site named this publish policy for the copies with `.out_retry(..)`. Machinery;
/// never named directly.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct CopiesThrough<Policy>(PhantomData<fn() -> Policy>);

/// The envelope of the publisher the retry copies leave through. Machinery; never named directly.
#[doc(hidden)]
pub trait CopyEnvelope<B: Broker> {
    /// Whether that envelope has headers.
    type Envelope: EnvelopeKind;
}

impl<B> CopyEnvelope<B> for DefaultCopies
where
    B: Broker,
    Connected<B>: DefaultPublish,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live: Publisher,
{
    type Envelope = <<<<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live as Publisher>::Payload as PayloadForm>::Envelope;
}

impl<B, Policy> CopyEnvelope<B> for CopiesThrough<Policy>
where
    B: Broker,
    Policy: PublishPolicy<Connected<B>>,
    Policy::Live: Publisher,
{
    type Envelope = <<Policy::Live as Publisher>::Payload as PayloadForm>::Envelope;
}

/// A publisher envelope the framework's retry count can ride on. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`max_attempts(..)` cannot be applied to `{Source}`: nothing counts the attempts",
    label = "the publisher of its retry copies writes no headers, so the retry count has nowhere \
             to travel",
    note = "name a publisher that writes headers with `.out_retry(policy)` after the declaration, \
            or remove the `.out_retry(..)` that names one without them",
    note = "or subscribe in a mode in which the broker counts the deliveries itself, if the \
            subscription has one",
    note = "or, for a single attempt, which needs no count, remove `.max_attempts(..)` and \
            return `HandlerOutcome::drop()` on a failure; `.dead_letter(..)` alone takes the \
            first failure"
)]
pub trait KeepsCount<Source> {}

impl<Source> KeepsCount<Source> for Headered {}

/// A subscription that reads the retry count back. Never implemented for [`PayloadOnly`], which
/// is what a [`Bare`] copy path asks. Machinery; never named directly.
// A second trait beside `KeepsCount`: here no publisher helps, and the text has to say so.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`max_attempts(..)` cannot be applied to `{Source}`: nothing counts the attempts",
    label = "this subscription reads the payload alone, so a retry count in a header never comes \
             back to it",
    note = "subscribe in a mode in which the broker counts the deliveries itself, if the \
            subscription has one",
    note = "or read it in a format with headers, if the broker offers one; no publisher named \
            with `.out_retry(..)` helps here",
    note = "or, for a single attempt, which needs no count, remove `.max_attempts(..)` and \
            return `HandlerOutcome::drop()` on a failure; `.dead_letter(..)` alone takes the \
            first failure"
)]
pub trait ReadsCount<Source> {}

// Without one impl the compiler prints where the whole route list is mounted instead.
impl<Source> ReadsCount<Source> for Headered {}

/// Whether the deliveries of a subscription on this copy path are counted, where the copies leave
/// through the publisher `Via` names. Machinery; never named directly.
// Every path that names a type has an impl below, whose own failure reports through
// `KeepsCount` or `ReadsCount`. What is left is a path nobody named: a service generic over its descriptor.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`max_attempts(..)` cannot be applied to `{Source}`: how its deliveries are \
               counted is not known here",
    label = "the bounds here do not say how `{Source}` sends its retry copies",
    note = "add it to the `where` clause, with the connected type of your broker for `C`: \
            `S: SubscriptionSource<C, Copies = AddressedCopies>`, or the `Copies` your \
            descriptors declare"
)]
pub trait CountSource<B: Broker, Via, Source> {
    /// [`CountsDeliveries::uncounted`] of `source`; `None` on a path that asks nothing.
    // On this trait so that the answer is asked under the bound a declaration is judged by anyway.
    fn uncounted(_source: &Source) -> Option<&'static str> {
        None
    }
}

// The broker applies the declaration itself, or counts the deliveries itself.
impl<B: Broker, Via, Source> CountSource<B, Via, Source> for BrokerMoves {}
impl<B, Via, Source, Path> CountSource<B, Via, Source> for Counted<Path>
where
    B: Broker,
    Source: CountsDeliveries<Connected<B>>,
{
    fn uncounted(source: &Source) -> Option<&'static str> {
        source.uncounted()
    }
}

// The count rides the copy, so the envelope the copy leaves in has to hold it.
impl<B, Via, Source> CountSource<B, Via, Source> for AddressedCopies
where
    B: Broker,
    Via: CopyEnvelope<B>,
    Via::Envelope: KeepsCount<Source>,
{
}

impl<B, Via, Source> CountSource<B, Via, Source> for NamedCopies
where
    B: Broker,
    Via: CopyEnvelope<B>,
    Via::Envelope: KeepsCount<Source>,
{
}

// The subscription reads the payload alone, so a count on a copy is never read back, whichever
// publisher `Via` names.
impl<B, Via, Source, Path> CountSource<B, Via, Source> for Bare<Path>
where
    B: Broker,
    PayloadOnly: ReadsCount<Source>,
{
}

/// What a descriptor answers about its broker's count, asked where the registration declares a
/// dead letter and no cap: the count its handler reads comes from it, and nothing about the copies
/// is judged. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`dead_letter(..)` cannot be applied to `{Source}`: how its deliveries are counted \
               is not known here",
    label = "the bounds here do not say how `{Source}` sends its retry copies",
    note = "add it to the `where` clause, with the connected type of your broker for `C`: \
            `S: SubscriptionSource<C, Copies = AddressedCopies>`, or the `Copies` your \
            descriptors declare"
)]
pub trait SourceAnswer<B: Broker, Source> {
    /// [`CountsDeliveries::uncounted`] of `source`; `None` on a path that asks nothing.
    fn uncounted(_source: &Source) -> Option<&'static str> {
        None
    }
}

impl<B: Broker, Source> SourceAnswer<B, Source> for BrokerMoves {}
impl<B: Broker, Source> SourceAnswer<B, Source> for AddressedCopies {}
impl<B: Broker, Source> SourceAnswer<B, Source> for NamedCopies {}
impl<B: Broker, Source, Path> SourceAnswer<B, Source> for Bare<Path> {}
impl<B, Source, Path> SourceAnswer<B, Source> for Counted<Path>
where
    B: Broker,
    Source: CountsDeliveries<Connected<B>>,
{
    fn uncounted(source: &Source) -> Option<&'static str> {
        source.uncounted()
    }
}

/// Where the retry copies go: `None` where a transform names the destination per delivery.
#[derive(Debug)]
struct CopiesTo(Option<CopiedName>);

impl fmt::Display for CopiesTo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(name) => write!(f, "`{name}`"),
            None => f.write_str("a destination named per delivery"),
        }
    }
}

/// What a refusal says of its registration before the way out every one of them has.
#[derive(Debug)]
enum Why {
    /// The source's own reason, which names its way out: the general advice could contradict it.
    Told(&'static str),
    /// No reason, and the subscription reads no headers, so no publisher helps.
    PayloadAlone,
    /// No reason, and the publisher of the retry copies writes no headers at this destination.
    Publisher(CopiesTo),
}

/// What a refusal says where the source gives no reason, before the header's side.
const UNEXPLAINED: &str = "The broker's count: this subscription does not declare that the broker \
                           counts its deliveries. The retry header: ";

impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Told(reason) => write!(f, "{reason}. "),
            Self::PayloadAlone => write!(
                f,
                "{UNEXPLAINED}this subscription reads the payload alone, so a count on a copy \
                 never comes back to it. Subscribe in a mode in which the broker counts the \
                 deliveries itself, if the subscription has one, or read it in a format with \
                 headers, if the broker offers one; no publisher named with `.out_retry(..)` \
                 helps here. "
            ),
            Self::Publisher(destination) => write!(
                f,
                "{UNEXPLAINED}a retry copy to {destination} is sent without headers. Name a \
                 publisher that writes headers with `.out_retry(policy)` after the declaration, \
                 remove the `.out_retry(..)` that names one without them, or subscribe in a mode \
                 in which the broker counts the deliveries itself, if the subscription has one. "
            ),
        }
    }
}

/// A registration allows a second attempt, and nothing counts its deliveries.
///
/// Raised at startup: the publisher's envelope by name and the subscription's mode are values,
/// which the compile-time check cannot read.
#[derive(Debug, Error)]
#[error(
    "subscription `{subscription}`: `max_attempts({attempts})` cannot be applied: nothing counts \
     the attempts. {why}Or declare `max_attempts(1)`, which ends a message at its first failure \
     and needs no count, or remove `.max_attempts(..)`"
)]
pub(crate) struct UncountedRetryError {
    subscription: CopiedName,
    attempts: NonZeroU32,
    why: Why,
}

/// Whether the broker's count is one a cap reads: the copy path promises it and the descriptor's
/// value keeps it.
pub(crate) fn counted_by_broker<Path: CopyPath>(uncounted: Option<&'static str>) -> bool {
    Path::COUNTS && uncounted.is_none()
}

/// Checks that the deliveries of a subscription are counted, where its registration allows more
/// than one attempt and publishes retry copies.
///
/// One attempt (`max_attempts(1)`, a lone `dead_letter(..)`) ends a message at its first failure:
/// no copy goes back to the subscription, so there is nothing to count. `uncounted` is the
/// descriptor's answer, `destination` the name the copies go to (`None` where a transform names it
/// per delivery) and `keeps_headers` whether a copy sent there does.
///
/// # Errors
///
/// [`UncountedRetryError`] where neither the broker nor a header the subscription reads back
/// counts.
pub(crate) fn require_count<Path: CopyPath, Sub: Subscriber>(
    subscription: &str,
    declaration: &RetryDeclaration,
    uncounted: Option<&'static str>,
    destination: Option<&str>,
    keeps_headers: bool,
) -> Result<(), UncountedRetryError> {
    let Some(attempts) = declaration.max_attempts().filter(|cap| cap.get() > 1) else {
        return Ok(());
    };
    let counted_by_header = Path::READS_HEADERS && Sub::READS_HEADERS && keeps_headers;
    if counted_by_broker::<Path>(uncounted) || counted_by_header {
        return Ok(());
    }
    // Without a reason a `Bare` path that is not `Counted` does not compile under a cap, so what
    // is at fault is the subscriber's format or the publisher.
    let why = match uncounted.filter(|_| Path::COUNTS) {
        Some(reason) => Why::Told(reason),
        None if !Sub::READS_HEADERS => Why::PayloadAlone,
        None => Why::Publisher(CopiesTo(destination.map(diagnostic_name))),
    };
    Err(UncountedRetryError {
        subscription: diagnostic_name(subscription),
        attempts,
        why,
    })
}

/// Fits the headers of one copy to the envelope it leaves in. Where `publisher` keeps no headers
/// at `destination` the copy is the payload alone: sent with them it would be refused, after the
/// original was already dropped. The retry count and the publisher's own constants going is
/// expected; anything else is warned about. Returns whether the destination keeps headers.
pub(crate) fn headers_of_copy<Live: Publisher>(
    publisher: &Live,
    headers: &mut HeaderSet,
    subscription: &str,
    destination: &str,
) -> bool {
    if publisher.carries_headers(destination) {
        return true;
    }
    let base = publisher.base_headers();
    if headers.iter().any(|(name, value)| {
        !name.eq_ignore_ascii_case(RETRY_COUNT_HEADER)
            && base.and_then(|base| base.get(name)) != Some(value)
    }) {
        warn!(
            target: "ruststream::dispatch",
            subscription = %subscription,
            destination = %destination,
            "this destination takes no headers: the copy is sent without the delivery's headers",
        );
    }
    *headers = HeaderSet::new();
    false
}
