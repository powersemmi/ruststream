//! Whether a registration that declares `max_attempts(..)` or `dead_letter(..)` has something
//! that counts its deliveries. The types the mount site names decide it at compile time: the
//! envelope of the publisher its retry copies leave through, and the subscription's copy path.
//! What only a value knows, the publisher's envelope by name and the subscription's mode, is
//! asked when the subscription opens, and each copy is fitted to the envelope it leaves in.

use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU32;

use ruststream_core::FitsLayers;
use ruststream_core::diag::warn;
use thiserror::Error;

use crate::copied::{CopiedName, diagnostic_name};
use crate::dispatch::RETRY_COUNT_HEADER;
use crate::{
    AddressedCopies, Bare, Broker, BrokerMoves, Connected, CopyPath, Counted, CountsDeliveries,
    DefaultPublish, EnvelopeKind, HeaderSet, Headered, NamedCopies, PayloadForm, PayloadOnly,
    PublishPolicy, Publisher, QueueOf, RetryCopiesAndDeadLettersOf, RetryDeclaration,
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

/// The publisher the retry copies leave through, and its envelope. Machinery; never named
/// directly.
#[doc(hidden)]
pub trait CopyEnvelope<B: Broker> {
    /// That publisher.
    type Live: Publisher;
    /// Whether its envelope has headers.
    type Envelope: EnvelopeKind;
}

impl<B> CopyEnvelope<B> for DefaultCopies
where
    B: Broker,
    Connected<B>: DefaultPublish,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live: Publisher,
{
    type Live = <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live;
    type Envelope = <<Self::Live as Publisher>::Payload as PayloadForm>::Envelope;
}

impl<B, Policy> CopyEnvelope<B> for CopiesThrough<Policy>
where
    B: Broker,
    Policy: PublishPolicy<Connected<B>>,
    Policy::Live: Publisher,
{
    type Live = Policy::Live;
    type Envelope = <<Policy::Live as Publisher>::Payload as PayloadForm>::Envelope;
}

/// The retry copies of a subscription that copies its retries fit the publish layers of `Pipe`.
/// Machinery; never named directly.
#[doc(hidden)]
pub trait CopiesUnder<B: Broker, Pipe, Via, Source> {}

// The broker moves the delivery itself, so no copy runs a layer.
impl<B: Broker, Pipe, Via, Source> CopiesUnder<B, Pipe, Via, Source> for BrokerMoves {}

impl<B, Pipe, Via, Source> CopiesUnder<B, Pipe, Via, Source> for AddressedCopies
where
    B: Broker,
    Via: CopyEnvelope<B>,
    QueueOf<Via::Live, RetryCopiesAndDeadLettersOf<Source>>: FitsLayers<Pipe>,
{
}

impl<B, Pipe, Via, Source> CopiesUnder<B, Pipe, Via, Source> for NamedCopies
where
    B: Broker,
    Via: CopyEnvelope<B>,
    QueueOf<Via::Live, RetryCopiesAndDeadLettersOf<Source>>: FitsLayers<Pipe>,
{
}

/// A publisher envelope the framework's retry count can ride on. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`max_attempts(..)` or `dead_letter(..)` cannot be applied to `{Source}`: nothing \
               counts the attempts",
    label = "the publisher of its retry copies writes no headers, so the retry count has nowhere \
             to travel",
    note = "name a publisher that writes headers with `.out_retry(policy)` after the declaration, \
            or remove the `.out_retry(..)` that names one without them",
    note = "or subscribe in a mode in which the broker counts the deliveries itself, if the \
            subscription has one",
    note = "or remove `.max_attempts(..)` and `.dead_letter(..)`: a dead letter needs the count \
            as a cap does"
)]
pub trait KeepsCount<Source> {}

impl<Source> KeepsCount<Source> for Headered {}

/// A subscription that reads the retry count back. Never implemented for [`PayloadOnly`], which
/// is what a [`Bare`] copy path asks. Machinery; never named directly.
// A second trait beside `KeepsCount`: here no publisher helps, and the text has to say so.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`max_attempts(..)` or `dead_letter(..)` cannot be applied to `{Source}`: nothing \
               counts the attempts",
    label = "this subscription reads the payload alone, so a retry count in a header never comes \
             back to it",
    note = "subscribe in a mode in which the broker counts the deliveries itself, if the \
            subscription has one",
    note = "or read it in a format with headers, if the broker offers one; no publisher named \
            with `.out_retry(..)` helps here",
    note = "or remove `.max_attempts(..)` and `.dead_letter(..)`: a dead letter needs the count \
            as a cap does"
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
    message = "`max_attempts(..)` or `dead_letter(..)` cannot be applied to `{Source}`: how its \
               deliveries are counted is not known here",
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

/// The steps of a declaration that need a count, as the mount site writes them.
#[derive(Debug, Clone, Copy)]
struct Declared {
    max_attempts: Option<NonZeroU32>,
    dead_letter: bool,
}

impl fmt::Display for Declared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(attempts) = self.max_attempts {
            write!(f, "`max_attempts({attempts})`")?;
            if self.dead_letter {
                f.write_str(" and ")?;
            }
        }
        if self.dead_letter {
            f.write_str("`dead_letter(..)`")?;
        }
        Ok(())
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

/// Why no header counts the deliveries: which side of the registration has no headers.
#[derive(Debug)]
enum HeaderFault {
    /// The publisher of the retry copies writes none at this destination.
    Publisher(CopiesTo),
    /// The subscription reads the payload alone, whichever publisher sends the copies.
    Subscription,
}

impl fmt::Display for HeaderFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("The retry header: ")?;
        match self {
            Self::Publisher(destination) => write!(
                f,
                "a retry copy to {destination} is sent without headers. Name a publisher that \
                 writes headers with `.out_retry(policy)` after the declaration, or remove the \
                 `.out_retry(..)` that names one without them. Or subscribe in a mode in which \
                 the broker counts the deliveries itself, if the subscription has one. "
            )?,
            Self::Subscription => f.write_str(
                "this subscription reads the payload alone, so a count in a header never comes \
                 back to it. Subscribe in a mode in which the broker counts the deliveries \
                 itself, if the subscription has one. Or read it in a format with headers, if \
                 the broker offers one; no publisher named with `.out_retry(..)` helps here. ",
            )?,
        }
        f.write_str(
            "Or remove `.max_attempts(..)` and `.dead_letter(..)`: a dead letter needs the count \
             as a cap does",
        )
    }
}

/// A registration declared a cap or a dead letter, and nothing counts its deliveries.
///
/// Raised at startup: the publisher's envelope by name and the subscription's mode are values,
/// which the compile-time check cannot read.
#[derive(Debug, Error)]
#[error(
    "subscription `{subscription}`: {declared} cannot be applied: nothing counts the attempts. \
     The broker's count: {broker}. {header}"
)]
pub(crate) struct UncountedRetryError {
    subscription: CopiedName,
    declared: Declared,
    /// Why the broker's own count does not stand in.
    broker: &'static str,
    header: HeaderFault,
}

/// Whether the broker's count is one a cap reads: the copy path promises it and the descriptor's
/// value keeps it.
pub(crate) fn counted_by_broker<Path: CopyPath>(uncounted: Option<&'static str>) -> bool {
    Path::COUNTS && uncounted.is_none()
}

/// Checks that the deliveries of a subscription are counted, where its registration declared a
/// cap or a dead letter and publishes retry copies.
///
/// `uncounted` is the descriptor's answer, `destination` the name the copies go to (`None` where
/// a transform names it per delivery) and `keeps_headers` whether a copy sent there does.
///
/// # Errors
///
/// [`UncountedRetryError`] where neither the broker nor a header on the copy counts.
pub(crate) fn require_count<Path: CopyPath>(
    subscription: &str,
    declaration: &RetryDeclaration,
    uncounted: Option<&'static str>,
    destination: Option<&str>,
    keeps_headers: bool,
) -> Result<(), UncountedRetryError> {
    let counted_by_header = Path::READS_HEADERS && keeps_headers;
    if declaration.declares_nothing() || counted_by_broker::<Path>(uncounted) || counted_by_header {
        return Ok(());
    }
    Err(UncountedRetryError {
        subscription: diagnostic_name(subscription),
        declared: Declared {
            max_attempts: declaration.max_attempts(),
            dead_letter: declaration.dead_letter().is_some(),
        },
        broker: uncounted
            .filter(|_| Path::COUNTS)
            .unwrap_or("this subscription does not declare that the broker counts its deliveries"),
        header: if Path::READS_HEADERS {
            HeaderFault::Publisher(CopiesTo(destination.map(diagnostic_name)))
        } else {
            HeaderFault::Subscription
        },
    })
}

/// Fits the headers of one copy to the envelope it leaves in. Where `publisher` keeps no headers
/// at `destination` the copy is the payload alone: sent with them it would be refused, after the
/// original was already dropped. The retry count going is expected; anything else is warned about.
pub(crate) fn headers_of_copy<Live: Publisher>(
    publisher: &Live,
    headers: &mut HeaderSet,
    subscription: &str,
    destination: &str,
) {
    if publisher.carries_headers(destination) {
        return;
    }
    if headers
        .iter()
        .any(|(name, _)| !name.eq_ignore_ascii_case(RETRY_COUNT_HEADER))
    {
        warn!(
            target: "ruststream::dispatch",
            subscription = %subscription,
            destination = %destination,
            "this destination takes no headers: the copy is sent without the delivery's headers",
        );
    }
    *headers = HeaderSet::new();
}
