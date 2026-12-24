//! Settling a delivery by its handler's outcome: the ack, the nack, and the copies the runtime
//! publishes for a retry or a dead letter.

#[cfg(ruststream_alloc)]
use alloc::string::ToString;
#[cfg(ruststream_alloc)]
use alloc::sync::Arc;
use core::time::Duration;
use ruststream_core::MaybeSendSync;

#[cfg(ruststream_alloc)]
use crate::copied::CopiedPayload;
#[cfg(ruststream_alloc)]
use crate::copied::copy_or_empty;
#[cfg(ruststream_alloc)]
use futures::FutureExt;
use ruststream_core::diag::warn;

#[cfg(all(feature = "testing", ruststream_alloc))]
use super::harness_scope;
use super::{Delivery, RETRY_COUNT_HEADER, Slot};
#[cfg(doc)]
use crate::IncomingMessage;
#[cfg(ruststream_alloc)]
use crate::OutgoingMessage;
#[cfg(ruststream_alloc)]
use crate::Str;
#[cfg(ruststream_alloc)]
use crate::handler::Continuation;
use crate::handler::HandlerResult;
#[cfg(not(ruststream_alloc))]
use crate::host::KeptCopies;
use crate::host::{HostDetach, PrepareKept, detach_continuation};
#[cfg(ruststream_alloc)]
use crate::publish::PublishContext;
use crate::publish_failure::Reaction;
#[cfg(ruststream_alloc)]
use crate::publish_failure::publish_done;
#[cfg(not(ruststream_alloc))]
use crate::publish_failure::{Gathers, Unpublished};
#[cfg(ruststream_alloc)]
use crate::publish_failure::{Refusal, publish_lost};
#[cfg(ruststream_alloc)]
use crate::redelivery::CopyName;
use crate::redelivery::RetryCopies;
#[cfg(ruststream_alloc)]
use crate::redelivery::RetryRoute;
#[cfg(all(feature = "testing", ruststream_alloc))]
use crate::testing::coordinator::{Coordinator, in_harness_scope};
use crate::{AckError, HeaderSet, RetryDeclaration, Settle};
#[cfg(ruststream_alloc)]
use ruststream_core::Places;

mod keep;

use keep::keep_copy;

/// Parses the current [`RETRY_COUNT_HEADER`] value, defaulting to zero when absent or malformed.
fn current_retry_count(headers: &HeaderSet) -> u64 {
    headers
        .get_str(RETRY_COUNT_HEADER)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Settles one delivery by `outcome`, logging an ack / nack failure without propagating it.
///
/// The single place a settlement reaches the broker, single-message and batch paths alike: a
/// second one would be free to answer a [`NackAfter`](HandlerResult::NackAfter) differently, and
/// the retry path below is exactly the part that is easy to leave out.
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
pub(crate) async fn settle_outcome<M, C, Host>(
    slot: &mut Slot<M>,
    outcome: HandlerResult,
    name: &str,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    let ack_result = match outcome {
        HandlerResult::Ack => slot.take().ack().await,
        HandlerResult::Nack { requeue: false } => slot.take().nack(false).await,
        HandlerResult::Nack { requeue: true } => {
            settle_retry(slot, name, &mut None, delivery, host, build_cx).await
        }
        HandlerResult::NackAfter { delay } => {
            settle_nack_after(slot, name, delay, &mut None, delivery, host, build_cx).await
        }
    };
    if let Err(err) = ack_result {
        warn!(
            target: "ruststream::dispatch",
            subscription = %name,
            error = %err,
            "ack / nack failed",
        );
    }
}

/// [`settle_outcome`] for an outcome that may carry the handler's `.error` continuation, which a
/// publish the runtime makes for the settlement hands its failure to.
///
/// On a mount where the runtime publishes no copy (the broker moves deliveries itself) the
/// continuation can never run, and a warning says so each time such an outcome arrives.
// Each part is the delivery's own or the runner's; bundling them would hide which is which.
#[allow(clippy::too_many_arguments)]
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
pub(crate) async fn settle_reacting<M, C, Host>(
    slot: &mut Slot<M>,
    outcome: HandlerResult,
    mut reaction: Option<Reaction>,
    name: &str,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    if reaction.is_some() && copy_path(host).is_none() {
        warn!(
            target: "ruststream::dispatch",
            subscription = %name,
            "the outcome carries an `.error` continuation, but the runtime publishes no copy for \
             this subscription (the broker moves its deliveries itself); the continuation never \
             runs",
        );
    }
    let ack_result = match outcome {
        HandlerResult::Ack => slot.take().ack().await,
        HandlerResult::Nack { requeue: false } => slot.take().nack(false).await,
        HandlerResult::Nack { requeue: true } => {
            settle_retry(slot, name, &mut reaction, delivery, host, build_cx).await
        }
        HandlerResult::NackAfter { delay } => {
            settle_nack_after(slot, name, delay, &mut reaction, delivery, host, build_cx).await
        }
    };
    if let Err(err) = ack_result {
        warn!(
            target: "ruststream::dispatch",
            subscription = %name,
            error = %err,
            "ack / nack failed",
        );
    }
    // No publish took the reaction: the delivery settled without the runtime publishing a copy,
    // so what the handler registered beside `.error` runs now.
    #[cfg(ruststream_alloc)]
    if let Some(then) = reaction.and_then(Reaction::into_then) {
        detach_continuation!(host, then);
    }
    #[cfg(not(ruststream_alloc))]
    match reaction.map(Reaction::into_unpublished) {
        Some(Unpublished::Then(Some(then))) => detach_continuation!(host, then),
        Some(Unpublished::Part(index)) => {
            // Tells the fan of the batch outcome that this element made no publish; the last
            // element's report runs the outcome's closure and follow-up. In place, not a layer of
            // its own: the chain of futures of a registration is as deep as the recursion limit
            // allows.
            if let Some(fan) = host.kept().and_then(KeptCopies::fan) {
                fan.report(index, Ok(())).await;
            }
        }
        Some(Unpublished::Then(None)) | None => {}
    }
}

/// Where the next copy of one delivery goes, read off the registration's declaration and the
/// count the delivery carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Redelivery<'a> {
    /// Back to the subscription itself: the attempts are not spent and no destination has taken
    /// the copies over.
    Subscription,
    /// To the declared destination.
    DeadLetter {
        /// Where the copy is published.
        destination: &'a str,
        /// Whether it goes there because the attempts are spent, rather than because the
        /// registration named a destination and no cap.
        at_cap: bool,
    },
    /// Rejected without a copy: the attempts are spent and the registration named nowhere to send
    /// it. A rejection keeps the broker's own dead-letter policy in play where one is configured.
    Reject,
}

/// How many times this message has been delivered, counting this delivery.
///
/// The broker's own count where the transport keeps one, the framework's header otherwise, never
/// both. A transport that counts its deliveries answers for all of them, the ones a delay or a
/// requeue brought round included. The header starts absent and is incremented on every copy
/// published for the delivery, so the first delivery counts as one either way.
fn attempt_of<M: Settle>(msg: &M) -> u64 {
    msg.redelivery_count()
        .unwrap_or_else(|| current_retry_count(msg.headers()) + 1)
}

/// Reads the registration's declaration against this delivery.
fn redelivery_of<'d, M: Settle>(msg: &M, declaration: &'d RetryDeclaration) -> Redelivery<'d> {
    match (declaration.max_attempts(), declaration.dead_letter()) {
        (Some(cap), destination) if attempt_of(msg) >= u64::from(cap.get()) => {
            destination.map_or(Redelivery::Reject, |destination| Redelivery::DeadLetter {
                destination,
                at_cap: true,
            })
        }
        (None, Some(destination)) => Redelivery::DeadLetter {
            destination,
            at_cap: false,
        },
        _ => Redelivery::Subscription,
    }
}

/// Settles an immediate retry ([`Nack { requeue: true }`](HandlerResult::Nack)).
///
/// A registration that declared neither a cap nor a destination gets the broker's own requeue,
/// which is what an immediate retry has always been. Under a declaration the outcome obeys it:
/// where the transport counts its own redeliveries the requeue stays the broker's and the count
/// is read from the delivery, and where it counts none the runtime publishes the copy itself so
/// that the framework's header carries the count forward and the cap applies to an immediate
/// retry as it does to a delayed one.
///
/// A registration whose copies the broker moves itself is never capped here, exactly as on the
/// native delayed path: the broker's requeue is the immediate retry, and the declaration reached
/// the subscription descriptor at startup for the broker to apply. Reading the cap here would
/// settle a spent delivery with a plain rejection, and on a queue that deletes a rejected
/// delivery (SQS) that loses the message instead of leaving it to the redrive policy.
///
/// # Errors
///
/// Returns the [`AckError`] from settling the original delivery.
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
async fn settle_retry<M, C, Host>(
    slot: &mut Slot<M>,
    name: &str,
    reaction: &mut Option<Reaction>,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) -> Result<(), AckError>
where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    if delivery.declaration.declares_nothing() {
        return slot.take().nack(true).await;
    }
    // The broker moves this subscription's deliveries itself: its requeue is what an immediate
    // retry is, and the declaration is the broker's to apply, so no cap is read here, as on the
    // native delayed path.
    let Some(path) = copy_path(host) else {
        return slot.take().nack(true).await;
    };
    match redelivery_of(slot.get(), &delivery.declaration) {
        // The broker counts its own redeliveries, so its requeue carries the count forward and
        // there is nothing for a copy to add.
        Redelivery::Subscription if slot.get().redelivery_count().is_some() => {
            slot.take().nack(true).await
        }
        Redelivery::Subscription => {
            send_copy(
                slot,
                name,
                Target::Subscription,
                None,
                reaction,
                path,
                delivery,
                host,
                build_cx,
            )
            .await
        }
        Redelivery::DeadLetter {
            destination,
            at_cap,
        } => {
            dead_letter(
                slot,
                name,
                destination,
                at_cap,
                reaction,
                path,
                delivery,
                host,
                build_cx,
            )
            .await
        }
        Redelivery::Reject => reject_spent(slot, name).await,
    }
}

/// The way a copy of a failed delivery leaves: the subscription's retry publisher, or
/// the store of copies the runner's host keeps in place.
#[cfg(ruststream_alloc)]
enum CopyPath<'a, Retry, Kept> {
    /// A copy published through the registration's retry publisher, its timer the runner's
    /// detached work.
    #[cfg(ruststream_alloc)]
    Published(&'a Arc<RetryRoute<Retry>>),

    /// A copy written into a record of the host's store, published from there.
    Kept(&'a Kept),
}

/// The way a copy of a failed delivery leaves: the store of copies the runner's host keeps in
/// place, the only path of a build without a heap.
#[cfg(not(ruststream_alloc))]
enum CopyPath<'a, Kept> {
    /// A copy written into a record of the host's store, published from there.
    Kept(&'a Kept),
}

/// The copy path of a host `Host`.
#[cfg(ruststream_alloc)]
type HostPath<'a, Host> = CopyPath<'a, <Host as HostDetach>::Retry, <Host as HostDetach>::Kept>;
/// The copy path of a host `Host`.
#[cfg(not(ruststream_alloc))]
type HostPath<'a, Host> = CopyPath<'a, <Host as HostDetach>::Kept>;

/// Where one copy goes.
#[derive(Debug, Clone, Copy)]
pub(super) enum Target<'a> {
    /// Back to the subscription: the destination the mount site or the descriptor named.
    Subscription,
    /// To the declared dead-letter destination.
    DeadLetter(&'a str),
}

/// The copy path of this delivery: the registration's retry publisher where the host carries
/// one, the host's store of kept copies otherwise; `None` where the broker moves the delivery
/// itself.
fn copy_path<Host: HostDetach>(host: &Host) -> Option<HostPath<'_, Host>> {
    #[cfg(ruststream_alloc)]
    if let Some(route) = host.retry() {
        return Some(CopyPath::Published(route));
    }
    host.kept().map(CopyPath::Kept)
}

/// Sends a copy of the delivery to `target` along `path`, now or after `delay`.
///
/// # Errors
///
/// See [`publish_copy`] and [`keep_copy`].
// Each part is the delivery's own or the runner's; bundling them would hide which is which.
#[allow(clippy::too_many_arguments)]
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
// Only the published path reads the delivery.
#[cfg_attr(not(ruststream_alloc), allow(unused_variables))]
async fn send_copy<M, C, Host>(
    slot: &mut Slot<M>,
    name: &str,
    target: Target<'_>,
    delay: Option<Duration>,
    reaction: &mut Option<Reaction>,
    path: HostPath<'_, Host>,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) -> Result<(), AckError>
where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    match path {
        #[cfg(ruststream_alloc)]
        CopyPath::Published(retry) => {
            publish_copy(
                slot, name, target, delay, reaction, retry, delivery, host, build_cx,
            )
            .await
        }
        CopyPath::Kept(kept) => {
            keep_copy(slot, name, target, delay, reaction, kept, host, build_cx).await
        }
    }
}

/// Settles a [`NackAfter`](HandlerResult::NackAfter) outcome, choosing native delayed redelivery
/// or the copy the runtime publishes.
///
/// When the broker reports native support (`supports_nack_after`), this defers to
/// [`Settle::nack_after`] and nothing is published - unless the delivery is already at
/// the registration's cap. The cap is read first, from the one count the transport has (see
/// [`attempt_of`]): the broker's own where it keeps one, the framework's header otherwise, never
/// both. A delivery at the cap goes to the declared dead-letter destination or is rejected,
/// exactly as on the copy path.
/// Where the broker moves a spent delivery itself the cap is not read on this path: the
/// declaration is the subscription descriptor's to map onto the broker's own mechanism.
///
/// Without native support this captures the message, drops the original, and schedules a copy of it
/// after the delay, with the [`RETRY_COUNT_HEADER`] incremented. A zero delay publishes the copy at
/// once, on the dispatch path, as an immediate retry does. The copy goes to the address the
/// subscription's descriptor reported at startup, not to the subscription's name: the two differ
/// wherever a subscription is a resource of its own. It leaves through the registration's retry
/// slot, so the mount site's transforms and the publisher's own headers reach it as they reach any
/// slot publish; it carries bytes already, so no codec encodes it and the call adjusts no
/// per-message settings.
///
/// Once the registration's attempts are spent the copy goes to the declared dead-letter
/// destination instead, immediately, and with no destination declared the delivery is rejected.
///
/// A transport with no settlement at all ([`AckError::Unsupported`] from `nack`, as on MQTT at
/// `QoS` 0, `ZeroMQ`, or Redis pub/sub) still gets the copy: there is no original to drop and no
/// redelivery of the broker's own to fall back on, so the copy is the only form the retry can
/// take.
///
/// Where the broker moves the subscription's deliveries itself and cannot hold one back, the
/// delivery is requeued at once, and a warning says the delay is dropped. A delivery the
/// declaration sends elsewhere (its attempts are spent, or a destination takes every copy) gets
/// the same requeue without the warning: the broker moves it on that requeue, so no delay was due.
///
/// # Errors
///
/// Returns the [`AckError`] from settling the original when the transport does settle but this
/// settle failed. The delivery then stays with the broker, which redelivers it on its own timers,
/// and a copy on top of that would duplicate the message; the caller logs the error.
///
/// # Cancel safety
///
/// A deferred copy runs on a task that sleeps for `delay`, spawned where the delivery runs and
/// tracked, so a graceful shutdown waits for the timer and the copy leaves before the broker
/// closes. It is at-most-once across a crash: if the process dies (or the runtime is dropped
/// without a graceful shutdown) before the timer fires, the copy is lost, since the original has
/// already been dropped. Brokers that need at-least-once delayed redelivery across a crash must
/// provide native support.
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
async fn settle_nack_after<M, C, Host>(
    slot: &mut Slot<M>,
    name: &str,
    delay: Duration,
    reaction: &mut Option<Reaction>,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) -> Result<(), AckError>
where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    if slot.get().supports_nack_after() {
        // The cap is read before the delay reaches the broker: a native redelivery would otherwise
        // circle past a cap nothing in this process ever gets to apply. It is read wherever this
        // process publishes the subscription's copies, because a crate that honours the delay by
        // republishing the delivery increments the header the cap counts with where the transport
        // counts nothing; a broker that moves a spent delivery itself applies the declaration
        // itself.
        if delivery.declaration.max_attempts().is_some()
            && let Some(path) = copy_path(host)
        {
            match redelivery_of(slot.get(), &delivery.declaration) {
                // Under a cap a destination takes only the spent deliveries.
                Redelivery::DeadLetter { destination, .. } => {
                    return dead_letter(
                        slot,
                        name,
                        destination,
                        true,
                        reaction,
                        path,
                        delivery,
                        host,
                        build_cx,
                    )
                    .await;
                }
                Redelivery::Reject => return reject_spent(slot, name).await,
                Redelivery::Subscription => {}
            }
        }
        let accepted = slot.take().nack_after(delay).await;
        // The broker holds this redelivery on its own timer, out of the harness's sight, so the
        // harness is told when it falls due.
        #[cfg(feature = "testing")]
        if accepted.is_ok()
            && let Some(coordinator) = delivery.hooks.coordinator()
        {
            coordinator.expect_redelivery(delivery.subscription, delay);
        }
        return accepted;
    }

    let Some(path) = copy_path(host) else {
        return requeue_now::<M, Host>(slot, name, &delivery.declaration).await;
    };

    match redelivery_of(slot.get(), &delivery.declaration) {
        Redelivery::Subscription => {
            send_copy(
                slot,
                name,
                Target::Subscription,
                Some(delay),
                reaction,
                path,
                delivery,
                host,
                build_cx,
            )
            .await
        }
        // A delivery that has run out of attempts is not retried, so the delay it asked for does
        // not apply to the copy that carries it away.
        Redelivery::DeadLetter {
            destination,
            at_cap,
        } => {
            dead_letter(
                slot,
                name,
                destination,
                at_cap,
                reaction,
                path,
                delivery,
                host,
                build_cx,
            )
            .await
        }
        Redelivery::Reject => reject_spent(slot, name).await,
    }
}

/// Requeues a delayed retry at once, on a broker that moves the subscription's deliveries itself
/// and cannot hold one back, or on a runner whose copies wait in a store the mount has none of.
///
/// # Errors
///
/// Returns the [`AckError`] from the requeue.
async fn requeue_now<M: Settle, Host: HostDetach>(
    slot: &mut Slot<M>,
    name: &str,
    declaration: &RetryDeclaration,
) -> Result<(), AckError> {
    // A delivery the declaration sends elsewhere is the broker's to move, and this requeue is
    // what moves it, so it was never due a delay. Only one that comes back loses its delay.
    if matches!(
        redelivery_of(slot.get(), declaration),
        Redelivery::Subscription
    ) {
        // The runner is a type, so which warning applies is settled at compile time.
        if Host::STORES_COPIES {
            warn!(
                target: "ruststream::dispatch",
                subscription = %name,
                "retry_after on a mount with no store of copies; requeuing immediately (the delay \
                 is dropped). A mount whose descriptor addresses its copies keeps them with \
                 `.retry_capacity::<CAP>()`",
            );
        } else {
            warn!(
                target: "ruststream::dispatch",
                subscription = %name,
                "retry_after on a broker with neither native delayed redelivery nor a copy path \
                 of its own; requeuing immediately (the delay is dropped)",
            );
        }
    }
    slot.take().nack(true).await
}

/// Sends the delivery to the declared dead-letter `destination` at once, saying so where it goes
/// there because its attempts are spent (`at_cap`).
///
/// # Errors
///
/// Returns the [`AckError`] from dropping the original, as [`publish_copy`] does.
// Each part is the delivery's own or the runner's; bundling them would hide which is which.
#[allow(clippy::too_many_arguments)]
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
async fn dead_letter<M, C, Host>(
    slot: &mut Slot<M>,
    name: &str,
    destination: &str,
    at_cap: bool,
    reaction: &mut Option<Reaction>,
    path: HostPath<'_, Host>,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) -> Result<(), AckError>
where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    if at_cap {
        warn_at_cap(name, attempt_of(slot.get()), Some(destination));
    }
    send_copy(
        slot,
        name,
        Target::DeadLetter(destination),
        None,
        reaction,
        path,
        delivery,
        host,
        build_cx,
    )
    .await
}

/// Rejects a delivery whose attempts are spent and which has nowhere declared to go.
///
/// # Errors
///
/// Returns the [`AckError`] from the rejection.
// Not an `async fn`: a frame of its own would sit between the caller and the nack for nothing.
fn reject_spent<M: Settle>(
    slot: &mut Slot<M>,
    name: &str,
) -> impl Future<Output = Result<(), AckError>> {
    warn_at_cap(name, attempt_of(slot.get()), None);
    slot.take().nack(false)
}

/// Says once per exhausted delivery where it went, because that is the point at which a message
/// stops coming back and an operator has to know.
fn warn_at_cap(name: &str, attempt: u64, destination: Option<&str>) {
    if let Some(destination) = destination {
        warn!(
            target: "ruststream::dispatch",
            subscription = %name,
            attempt,
            dead_letter = %destination,
            "retry attempts exhausted; publishing the delivery to the dead-letter destination",
        );
    } else {
        warn!(
            target: "ruststream::dispatch",
            subscription = %name,
            attempt,
            "retry attempts exhausted and no dead-letter destination is declared; rejecting the \
             delivery",
        );
    }
}

/// Whether the harness, rather than the runner, keeps this delivery's delayed copy.
#[cfg_attr(not(feature = "testing"), allow(unused_variables))]
#[cfg(ruststream_alloc)]
fn harness_schedules<C>(delivery: &Delivery<C>) -> bool {
    #[cfg(feature = "testing")]
    {
        delivery.hooks.coordinator().is_some()
    }
    #[cfg(not(feature = "testing"))]
    {
        false
    }
}

/// Drops the original delivery and sends a copy of it to `target`, now or after `delay`; a zero
/// delay is now.
///
/// A copy back to the subscription goes to the route's destination. The route has none only where
/// the registration's transforms name one per delivery; the copy then starts at the subscription's
/// own name, which is what the transforms read as the delivery's channel, and one of them renames
/// it. A dead letter leaves under its declared name, whatever the transforms write there.
///
/// # Errors
///
/// Returns the [`AckError`] from dropping the original where that failed and the transport does
/// settle: the delivery then stays with the broker, and a copy on top of it would duplicate the
/// message.
// The delivery is read only where a harness watches the copy.
#[cfg_attr(not(feature = "testing"), allow(unused_variables))]
// Each part is the delivery's own or the runner's; bundling them would hide which is which.
#[allow(clippy::too_many_arguments)]
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
#[cfg(ruststream_alloc)]
async fn publish_copy<M, C, Host>(
    slot: &mut Slot<M>,
    name: &str,
    target: Target<'_>,
    delay: Option<Duration>,
    reaction: &mut Option<Reaction>,
    retry: &Arc<RetryRoute<Host::Retry>>,
    delivery: &Delivery<C>,
    host: &Host,
    build_cx: fn(&M) -> C,
) -> Result<(), AckError>
where
    M: Settle,
    C: MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    let route = Arc::clone(retry);
    let subscription = Arc::clone(&route.subscription);
    let (destination, naming) = match target {
        Target::Subscription => (
            route
                .destination
                .clone()
                .unwrap_or_else(|| Arc::clone(&subscription)),
            CopyName::Transformable,
        ),
        Target::DeadLetter(declared) => (Arc::from(declared), CopyName::Declared),
    };

    // Settling consumes the message, so capture everything the copy needs first: its bytes, the
    // headers the handler saw, and the broker's own per-delivery context, which is what a
    // transform on this position reads. The bytes are lent on from here rather than handed over:
    // this path runs only after a delivery has failed, so a broker that keeps owned bytes copies
    // once there, where handing them over would cost the runtime a conversion on every retry.
    let msg = slot.get();
    let payload = copy_or_empty(msg.payload());
    let delivered = msg.headers().clone();
    let mut headers = delivered.clone();
    let next_count = current_retry_count(&headers) + 1;
    headers.insert(Str::from_static(RETRY_COUNT_HEADER), next_count.to_string());
    let context = build_cx(msg);

    // Drop the original so the broker does not also redeliver it; the copy carries the retry
    // forward. A transport with no settlement at all has nothing to drop and no redelivery of its
    // own, so there the copy is the only way the message survives: aborting on that error would
    // lose it. Any other settle failure leaves the delivery with the broker, which will redeliver
    // it on its own timers, so a copy on top would duplicate it.
    //
    // Under the harness the original's settlement closes its count before the copy's publish
    // opens the copy's; the hold keeps the reaction open across that gap until this function
    // returns, so `drive` cannot settle between the two.
    #[cfg(feature = "testing")]
    let _hold = delivery.hooks.coordinator().map(Coordinator::hold);
    // A delayed copy waits in the runner, so room for it is reserved before the original is
    // dropped: a runner whose store is full gets the delivery requeued, and the broker keeps it.
    let delay = delay.filter(|delay| !delay.is_zero());
    let reserved = delay.is_some() && !harness_schedules(delivery);
    if reserved && !host.reserve() {
        warn!(
            target: "ruststream::dispatch",
            subscription = %name,
            "the store of delayed retries is full; requeuing the delivery now",
        );
        return slot.take().nack(true).await;
    }
    match slot.take().nack(false).await {
        Ok(()) | Err(AckError::Unsupported) => {}
        Err(err) => {
            if reserved {
                host.release();
            }
            return Err(err);
        }
    }
    // The original is gone, so the runtime publishes the copy: what its result is handed to
    // travels with the copy from here.
    let reaction = reaction.take();

    // The copy's future is built when it is due, not when it is scheduled: the task that waits
    // out the delay then holds the copy's data and the timer, and the publish future takes the
    // timer's place once it has fired, so the task is as large as its larger half rather than
    // both.
    //
    // The copy leaves after the handler returned, so the harness watching the delivery is
    // handed on to it: the copy is one of the delivery's publishes.
    #[cfg(feature = "testing")]
    let scope = harness_scope(delivery);
    let republish = move |run_here: bool| {
        let republish = async move {
            let cx = PublishContext::new(&subscription, &delivered, &context);
            let copy =
                OutgoingMessage::new(destination.as_ref(), payload.as_ref()).with_headers(headers);
            // A deferred copy runs where there is a heap, which boxes a refused message: it keeps
            // no places.
            let sent = route
                .publisher
                .publish_copy(copy, naming, &cx, Places::none())
                .await;
            let done = copy_sent(
                sent,
                reaction,
                &subscription,
                &destination,
                route.input,
                payload,
            );
            // A delayed copy runs the continuation in its own task; an immediate one hands it back.
            if run_here {
                if let Some(reaction) = done {
                    reaction.await;
                }
                return None;
            }
            done
        };
        #[cfg(feature = "testing")]
        let republish = in_harness_scope(scope, republish);
        republish
    };

    // A zero delay is an immediate copy: a timer task for it would cost a task allocation and
    // two scheduler turns to publish the same copy a little later.
    let Some(delay) = delay else {
        // An immediate copy is awaited on the dispatch path: there is no timer to wait for, and a
        // detached task would let the loop pull the next delivery before this one is back. What
        // the handler's `.error` makes of a failure runs beside the loop.
        if let Some(reaction) = republish(false).await {
            detach_continuation!(host, reaction);
        }
        return Ok(());
    };

    // Under the harness the copy is scheduled through the coordinator, the way a broker schedules
    // its native delayed redelivery: `TestApp::advance` then fires it and counts it before it
    // drives the reaction, so a test sees the copy rather than a race.
    #[cfg(all(feature = "testing", feature = "tokio"))]
    if let Some(coordinator) = delivery.hooks.coordinator()
        && coordinator.times_on_tokio()
    {
        coordinator.schedule_redelivery_future(delay, republish(true).map(drop));
        return Ok(());
    }
    // The timer is the delivery's own work, so it runs where the delivery ran; being tracked, a
    // graceful shutdown waits for it and the copy leaves before the broker closes.
    host.detach_after_with(delay, move || republish(true).map(drop));
    Ok(())
}

/// What a copy's publish makes of its result: the `.then` that follows a success, and for a
/// failure the `.error` continuation, or a log line and the loss of the message without one.
#[cfg(ruststream_alloc)]
fn copy_sent(
    sent: Result<(), Refusal<'_>>,
    reaction: Option<Reaction>,
    subscription: &str,
    target: &str,
    input: &str,
    payload: CopiedPayload,
) -> Option<Continuation> {
    match sent {
        Ok(()) => publish_done(reaction),
        Err(refusal) => {
            // The copy's bytes are the ones this path holds, so a lending publisher's view of them
            // is answered with them, moved; the headers come back with the message.
            let (err, failed) = refusal.into_message(target, |_, _| payload);
            publish_lost(reaction, subscription, target, input, err, || failed)
        }
    }
}

#[cfg(test)]
#[cfg(ruststream_alloc)]
mod tests {
    use crate::Settle;
    use crate::handler::Continuation;
    use alloc::borrow::ToOwned;
    use core::future::ready;
    use core::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
    use ruststream_core::PublishOutcome;
    use std::io;

    use futures::{StreamExt, poll};
    use tokio::sync::mpsc;
    use tokio::task;
    use tokio::time;
    use tokio_util::task::TaskTracker;

    use super::super::fixtures::{PlainMessage, RejectingPublisher, Settlement};
    // Named one by one rather than globbed: the module is written over the contract traits,
    // and these tests drive the deliveries through the traits a broker implements.
    use super::{
        AckError, Arc, CopiedPayload, Delivery, Duration, HandlerResult, HeaderSet,
        OutgoingMessage, RETRY_COUNT_HEADER, RetryDeclaration, Slot, settle_nack_after,
        settle_outcome,
    };
    use crate::IncomingMessage;
    use crate::host::Detach;
    use crate::testkit::{Tracked, copying};
    use crate::{FromFramework, Lend, Publisher, Subscriber};
    use ruststream::memory::MemoryBroker;

    /// The per-delivery context of a registration that reads none: what a test delivery's transforms
    /// would see.
    fn unit_cx<M>(_msg: &M) {}

    /// A reading publisher that reports the address the payload reached it at, for the assertion the
    /// benchmarks cannot make: the in-memory broker redelivers natively, so no measured scenario
    /// reaches the deferred copy at all.
    #[derive(Clone)]
    struct FormReportingPublisher(mpsc::UnboundedSender<usize>);

    impl Publisher for FormReportingPublisher {
        type Payload = Lend;
        type Error = io::Error;
        type Options = ();

        fn send<'msg>(
            &self,
            msg: OutgoingMessage<'msg, &'msg [u8]>,
            _options: Option<&Self::Options>,
            _by: FromFramework,
        ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Lend>> {
            let _ = self.0.send(msg.into_payload().as_ptr() as usize);
            ready(Ok(()))
        }
    }

    fn plain(name_headers: &[(&str, &str)], settled: &Arc<AtomicU8>) -> PlainMessage {
        plain_on(name_headers, settled, Settlement::Accepted)
    }

    fn plain_on(
        name_headers: &[(&str, &str)],
        settled: &Arc<AtomicU8>,
        settlement: Settlement,
    ) -> PlainMessage {
        let mut headers = HeaderSet::new();
        for (k, v) in name_headers {
            headers.insert(
                (*k).to_owned(),
                CopiedPayload::copy_from_slice(v.as_bytes()),
            );
        }
        PlainMessage {
            payload: CopiedPayload::from_static(b"body"),
            headers,
            settled: Arc::clone(settled),
            settlement,
        }
    }

    #[tokio::test]
    async fn a_failed_acknowledgement_is_logged_rather_than_propagated() {
        // Settlement is best-effort: a broker that rejects the ack must not take the loop down.
        let settled = Arc::new(AtomicU8::new(0));
        settle_outcome(
            &mut Slot::new(plain_on(&[], &settled, Settlement::Rejected)),
            HandlerResult::Ack,
            "orders",
            &Delivery::empty(),
            &Tracked(TaskTracker::new()),
            unit_cx,
        )
        .await;
        settle_outcome(
            &mut Slot::new(plain_on(&[], &settled, Settlement::Rejected)),
            HandlerResult::drop(),
            "orders",
            &Delivery::empty(),
            &Tracked(TaskTracker::new()),
            unit_cx,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_deferred_republish_is_logged_rather_than_propagated() {
        let rejecting = RejectingPublisher::default();
        let attempts = Arc::clone(&rejecting.attempts);
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), rejecting, "orders");
        let settled = Arc::new(AtomicU8::new(0));
        settle_nack_after(
            &mut Slot::new(plain(&[], &settled)),
            "orders",
            Duration::from_secs(1),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();

        // The original is already dropped, so the failed republish loses the message; the point
        // is that the deferred task reports it instead of panicking the runtime.
        assert_eq!(settled.load(Ordering::SeqCst), 1);
        // The paused clock jumps to the copy's timer once nothing else can run.
        host.host.0.close();
        host.host.0.wait().await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "the deferred republish ran and was refused"
        );
    }

    /// The bytes of a deferred copy are the dispatch's own - it read them off the delivery before
    /// settling it - and a publisher that reads the payload is lent them: a broker that keeps owned
    /// bytes copies once here, on a path that runs only after a delivery has failed, instead of the
    /// runtime converting a buffer on every retry.
    #[tokio::test(start_paused = true)]
    async fn the_deferred_copy_lends_the_buffer_the_dispatch_holds() {
        let (reported, mut arrived) = mpsc::unbounded_channel();
        let delivery = Delivery::empty();
        let host = copying(
            Tracked(TaskTracker::new()),
            FormReportingPublisher(reported),
            "orders",
        );

        let settled = Arc::new(AtomicU8::new(0));
        let delivered = plain(&[], &settled);
        let delivered_at = delivered.payload().as_ptr() as usize;
        settle_nack_after(
            &mut Slot::new(delivered),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();

        time::advance(Duration::from_secs(30)).await;

        let at = arrived.recv().await.expect("the copy is published");
        assert_ne!(
            at, delivered_at,
            "and what it lends is the dispatch's own buffer, read off the delivery before it settled",
        );
    }

    /// The deferred copy goes to the address the subscription's source reported, which is not the
    /// subscription's own name wherever the two are separate resources (a Pub/Sub subscription and
    /// its topic). Publishing under the subscription name would reach nothing there.
    #[tokio::test(start_paused = true)]
    async fn fallback_defers_republish_to_the_reported_address_with_incremented_retry_count() {
        let broker = MemoryBroker::new();
        // Subscribe before publishing: the in-memory broker does not buffer earlier messages.
        let mut sub = broker.subscribe("orders");
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

        let settled = Arc::new(AtomicU8::new(0));
        let msg = plain(&[], &settled);
        settle_nack_after(
            &mut Slot::new(msg),
            "orders-workers",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();

        // The original is dropped (nack(false)), not requeued, so the broker will not redeliver it.
        assert_eq!(settled.load(Ordering::SeqCst), 1);

        // Nothing is republished before the delay elapses.
        let mut stream = core::pin::pin!(sub.stream());
        assert!(poll!(stream.next()).is_pending());

        time::advance(Duration::from_secs(30)).await;
        task::yield_now().await;

        let redelivered = stream.next().await.unwrap().unwrap();
        assert_eq!(redelivered.payload(), b"body");
        assert_eq!(
            redelivered.headers().get_str(RETRY_COUNT_HEADER),
            Some("1"),
            "the first deferred republish must carry retry-count 1",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_defers_republish_when_the_transport_cannot_settle() {
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("orders");
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

        let settled = Arc::new(AtomicU8::new(0));
        let msg = plain_on(&[], &settled, Settlement::Unsupported);
        settle_nack_after(
            &mut Slot::new(msg),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .expect("an unsettleable transport is not a settle failure");
        // The drop is still attempted; the transport just has nothing to drop it with.
        assert_eq!(settled.load(Ordering::SeqCst), 1);

        time::advance(Duration::from_secs(30)).await;
        task::yield_now().await;

        let mut stream = core::pin::pin!(sub.stream());
        let redelivered = stream
            .next()
            .await
            .expect("the deferred copy is the only way the message survives here")
            .unwrap();
        assert_eq!(redelivered.payload(), b"body");
        assert_eq!(redelivered.headers().get_str(RETRY_COUNT_HEADER), Some("1"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_settle_aborts_the_fallback() {
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("orders");
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

        let settled = Arc::new(AtomicU8::new(0));
        let msg = plain_on(&[], &settled, Settlement::Rejected);
        let failed = settle_nack_after(
            &mut Slot::new(msg),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .expect_err("a broker that rejected the settle must be reported");
        assert!(matches!(failed, AckError::Timeout));
        // The abort happens at the settle, so the drop was attempted before it was reported.
        assert_eq!(settled.load(Ordering::SeqCst), 1);

        time::advance(Duration::from_secs(30)).await;
        task::yield_now().await;

        // The original is still the broker's to redeliver, so a deferred copy would duplicate it.
        let mut stream = core::pin::pin!(sub.stream());
        assert!(poll!(stream.next()).is_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_increments_an_existing_retry_count() {
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("orders");
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

        let settled = Arc::new(AtomicU8::new(0));
        let msg = plain(&[(RETRY_COUNT_HEADER, "4")], &settled);
        settle_nack_after(
            &mut Slot::new(msg),
            "orders",
            Duration::from_secs(1),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();

        time::advance(Duration::from_secs(1)).await;
        task::yield_now().await;

        let mut stream = core::pin::pin!(sub.stream());
        let redelivered = stream.next().await.unwrap().unwrap();
        assert_eq!(redelivered.headers().get_str(RETRY_COUNT_HEADER), Some("5"));
    }

    /// A runner whose store for deferred copies holds `room` of them: it counts what it was
    /// handed and what was given back unused.
    struct Store {
        room: AtomicUsize,
        released: AtomicUsize,
        tasks: TaskTracker,
    }

    impl Store {
        fn with_room(room: usize) -> Self {
            Self {
                room: AtomicUsize::new(room),
                released: AtomicUsize::new(0),
                tasks: TaskTracker::new(),
            }
        }
    }

    impl Detach for Store {
        fn detach<Work>(&self, work: Work)
        where
            Work: Future<Output = ()> + Send + 'static,
        {
            drop(self.tasks.spawn(work));
        }

        fn detach_boxed(&self, work: Continuation) {
            drop(self.tasks.spawn(work));
        }

        fn detach_after<Work>(&self, delay: Duration, work: Work)
        where
            Work: Future<Output = ()> + Send + 'static,
        {
            drop(self.tasks.spawn(async move {
                time::sleep(delay).await;
                work.await;
            }));
        }

        fn reserve(&self) -> bool {
            let room = self.room.load(Ordering::SeqCst);
            if room == 0 {
                return false;
            }
            self.room.store(room - 1, Ordering::SeqCst);
            true
        }

        fn release(&self) {
            self.room.fetch_add(1, Ordering::SeqCst);
            self.released.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_store_requeues_the_delivery_instead_of_copying_it() {
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("orders");
        let delivery = Delivery::empty();
        let host = copying(Store::with_room(0), broker.publisher(), "orders");
        let settled = Arc::new(AtomicU8::new(0));
        settle_nack_after(
            &mut Slot::new(plain(&[], &settled)),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();
        // Requeued, not dropped: the broker keeps the message while the runner has no room.
        assert_eq!(settled.load(Ordering::SeqCst), 2);

        time::advance(Duration::from_secs(30)).await;
        task::yield_now().await;
        let mut stream = core::pin::pin!(sub.stream());
        assert!(poll!(stream.next()).is_pending(), "no copy was scheduled");
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_with_room_takes_the_copy() {
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("orders");
        let delivery = Delivery::empty();
        let host = copying(Store::with_room(1), broker.publisher(), "orders");
        let settled = Arc::new(AtomicU8::new(0));
        settle_nack_after(
            &mut Slot::new(plain(&[], &settled)),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();
        assert_eq!(settled.load(Ordering::SeqCst), 1);
        assert_eq!(
            host.host.room.load(Ordering::SeqCst),
            0,
            "the copy holds its room"
        );

        time::advance(Duration::from_secs(30)).await;
        task::yield_now().await;
        let mut stream = core::pin::pin!(sub.stream());
        assert_eq!(stream.next().await.unwrap().unwrap().payload(), b"body");
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_settle_gives_the_room_back() {
        let broker = MemoryBroker::new();
        let delivery = Delivery::empty();
        let host = copying(Store::with_room(1), broker.publisher(), "orders");
        let settled = Arc::new(AtomicU8::new(0));
        settle_nack_after(
            &mut Slot::new(plain_on(&[], &settled, Settlement::Rejected)),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .expect_err("the rejected settle is reported");
        assert_eq!(host.host.released.load(Ordering::SeqCst), 1);
        assert_eq!(host.host.room.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn without_a_copy_path_a_delay_falls_back_to_a_requeue() {
        let delivery = Delivery::empty();
        let host = Tracked(TaskTracker::new());
        let settled = Arc::new(AtomicU8::new(0));
        let msg = plain(&[], &settled);
        settle_nack_after(
            &mut Slot::new(msg),
            "orders",
            Duration::from_secs(30),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();
        // The broker moves this subscription's deliveries itself and has no delayed redelivery to
        // ride, so the requeue is all that is left - rather than dropping the message silently.
        assert_eq!(settled.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn native_support_defers_to_the_broker_nack_after() {
        // A native delivery: redelivered by its own timer, never through the retry publisher.
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("orders");
        let publisher = broker.publisher();
        publisher
            .send(
                OutgoingMessage::new("orders", b"native"),
                None,
                FromFramework::__VALUE,
            )
            .await
            .unwrap();

        // A separate broker backs the retry publisher; if the fallback fired, the republish would
        // land here and never on `sub`.
        let other = MemoryBroker::new();
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), other.publisher(), "orders");

        let msg = {
            let mut stream = core::pin::pin!(sub.stream());
            stream.next().await.unwrap().unwrap()
        };
        assert!(msg.supports_nack_after());
        settle_nack_after(
            &mut Slot::new(msg),
            "orders",
            Duration::from_secs(5),
            &mut None,
            &delivery,
            &host,
            unit_cx,
        )
        .await
        .unwrap();

        time::advance(Duration::from_secs(5)).await;
        task::yield_now().await;

        let mut stream = core::pin::pin!(sub.stream());
        let redelivered = stream.next().await.unwrap().unwrap();
        // Native redelivery keeps the original payload and adds no retry-count header.
        assert_eq!(redelivered.payload(), b"native");
        assert_eq!(redelivered.headers().get_str(RETRY_COUNT_HEADER), None);
    }

    /// A subscription whose deliveries the broker moves itself carries no retry path, so a
    /// declaration on it is the broker's to apply: an immediate retry stays the broker's requeue.
    #[tokio::test]
    async fn a_broker_moved_subscription_keeps_its_own_requeue_under_a_cap() {
        let delivery = Delivery::empty()
            .declaring(RetryDeclaration::new().with_max_attempts(crate::nonzero!(3u32)));
        let host = Tracked(TaskTracker::new());
        let settled = Arc::new(AtomicU8::new(0));
        settle_outcome(
            &mut Slot::new(plain(&[], &settled)),
            HandlerResult::retry(),
            "orders",
            &delivery,
            &host,
            unit_cx,
        )
        .await;
        assert_eq!(settled.load(Ordering::SeqCst), 2);
    }

    /// The same subscription at the cap: the declaration reached the descriptor at startup, so the
    /// runtime never reads it again here. A rejection would settle the delivery ahead of the move the
    /// broker was about to make, and on a queue that deletes a rejected delivery it would lose it.
    #[tokio::test]
    async fn a_broker_moved_spent_delivery_stays_the_brokers_requeue() {
        let delivery = Delivery::empty().declaring(
            RetryDeclaration::new()
                .with_max_attempts(crate::nonzero!(1u32))
                .with_dead_letter("orders.dead"),
        );
        let host = Tracked(TaskTracker::new());
        let settled = Arc::new(AtomicU8::new(0));
        settle_outcome(
            &mut Slot::new(plain(&[], &settled)),
            HandlerResult::retry(),
            "orders",
            &delivery,
            &host,
            unit_cx,
        )
        .await;
        assert_eq!(settled.load(Ordering::SeqCst), 2);
    }

    /// A registration that declares nothing keeps the immediate retry it always had, whatever the
    /// transport: no copy, no count, the broker's own requeue.
    #[tokio::test]
    async fn an_undeclared_immediate_retry_stays_a_broker_requeue() {
        let broker = MemoryBroker::new();
        let delivery = Delivery::empty();
        let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");
        let settled = Arc::new(AtomicU8::new(0));
        settle_outcome(
            &mut Slot::new(plain(&[], &settled)),
            HandlerResult::retry(),
            "orders",
            &delivery,
            &host,
            unit_cx,
        )
        .await;
        assert_eq!(settled.load(Ordering::SeqCst), 2);
    }
}
