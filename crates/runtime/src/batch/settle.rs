//! Settling a dispatched batch: the handler's [`BatchResult`] applied to each delivery behind it,
//! and what the harness records of the batch on the way.

use core::mem;
#[cfg(feature = "testing")]
use ruststream_core::__alloc::bytes::Bytes;

use ruststream_core::MaybeSendSync;
use ruststream_core::diag::error;

use super::{BatchResult, Collected, UniformFan};
#[cfg(not(ruststream_alloc))]
use super::{Element, Gathers};
#[cfg(any(feature = "std", feature = "testing"))]
use crate::batch::Gather;
use crate::batch::{BatchDrain, BatchVec};
use crate::dispatch::{Delivery, Slot, settle_outcome, settle_reacting};
use crate::handler::{HandlerOutcome, HandlerResult};
#[cfg(not(ruststream_alloc))]
use crate::host::KeptCopies;
use crate::host::{HostDetach, PrepareKept, detach_continuation};
use crate::publish_failure::Reaction;
use crate::redelivery::RetryCopies;
#[cfg(feature = "testing")]
use crate::testing::coordinator;
#[cfg(feature = "testing")]
use crate::testing::coordinator::Delivered;
#[cfg(feature = "testing")]
use crate::testing::coordinator::PendingRecord;
#[cfg(feature = "testing")]
use crate::testing::coordinator::RecordedValue;
#[cfg(feature = "testing")]
use crate::testing::{Bookkept, harness_section};
use crate::{BuildBatchContext, Settle};

/// Settles one element by its own outcome, as a single delivery is settled: an `.error` registered
/// on the outcome rides the settlement (with the `.and_after` beside it, which then follows the
/// publish the runtime makes), and an outcome without one detaches its continuation once settled.
///
/// The outcome without an `.error` is the common one and settles inline in the caller's loop, as
/// a batch did before the hook existed; only an element that registered one calls out.
macro_rules! settle_element {
    ($slot:expr, $outcome:expr, $subscription:expr, $delivery:expr, $host:expr) => {{
        let (status, after, error) = $outcome.into_parts();
        if let Some(error) = error {
            settle_reacting(
                $slot,
                status,
                Some(Reaction::new(error, after)),
                $subscription,
                $delivery,
                $host,
                C::build,
            )
            .await;
        } else {
            settle_outcome($slot, status, $subscription, $delivery, $host, C::build).await;
            // The continuation runs after this element is settled, on the tracked set so a
            // graceful shutdown drains it. At-most-once: a lost or panicking continuation never
            // redelivers the already-settled message.
            if let Some(after) = after {
                detach_continuation!($host, after);
            }
        }
    }};
}

/// Settles one element of a uniform outcome by the share its fan handed out: an outcome of its
/// own, or the part of the `.error` its mount's fan gathers.
#[cfg(ruststream_alloc)]
macro_rules! settle_slot {
    ($slot:expr, $element:expr, $subscription:expr, $delivery:expr, $host:expr) => {
        settle_element!($slot, $element, $subscription, $delivery, $host)
    };
}

/// See the `alloc` form.
#[cfg(not(ruststream_alloc))]
macro_rules! settle_slot {
    ($slot:expr, $element:expr, $subscription:expr, $delivery:expr, $host:expr) => {
        match $element {
            Element::Whole(outcome) => {
                settle_element!($slot, outcome, $subscription, $delivery, $host)
            }
            Element::Part(status, index) => {
                settle_reacting(
                    $slot,
                    status,
                    Some(Reaction::part(index)),
                    $subscription,
                    $delivery,
                    $host,
                    C::build,
                )
                .await;
            }
        }
    };
}

/// Hands out the deliveries of a batch to settle one at a time, each out of the slot it lends.
///
/// Dropped before it is done (a settle panicked), it leaves the deliveries not yet taken aside,
/// for the panic policy. A delivery a broker's `ack` / `nack` already took is consumed by type and
/// cannot be settled again.
struct Settling<'b, M> {
    waiting: BatchDrain<'b, M>,
    now: Slot<M>,
    #[cfg(any(feature = "std", feature = "testing"))]
    aside: &'b mut BatchVec<(Slot<M>, Option<HandlerResult>)>,
}

impl<'b, M> Settling<'b, M> {
    #[cfg_attr(
        not(any(feature = "std", feature = "testing")),
        allow(unused_variables, clippy::needless_pass_by_ref_mut)
    )]
    fn new(
        deliveries: &'b mut BatchVec<M>,
        aside: &'b mut BatchVec<(Slot<M>, Option<HandlerResult>)>,
    ) -> Self {
        Self {
            waiting: deliveries.drain(..),
            now: Slot::empty(),
            #[cfg(any(feature = "std", feature = "testing"))]
            aside,
        }
    }

    fn next(&mut self) -> Option<&mut Slot<M>> {
        let msg = self.waiting.next()?;
        self.now = Slot::new(msg);
        Some(&mut self.now)
    }
}

// Where nothing catches a panic there is no one to leave them to.
#[cfg(any(feature = "std", feature = "testing"))]
impl<M> Drop for Settling<'_, M> {
    fn drop(&mut self) {
        if self.now.is_filled() {
            self.aside.put((Slot::new(self.now.take()), None));
        }
        for msg in &mut self.waiting {
            self.aside.put((Slot::new(msg), None));
        }
    }
}

/// Applies one [`BatchResult`] to the accepted deliveries behind it - uniformly, or element by
/// element, spawning each per-element continuation on the tracked set after its settle.
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
pub(crate) fn settle_batch<'a, M, C, Host>(
    batch: &'a mut Collected<M>,
    result: &'a mut BatchResult,
    subscription: &'a str,
    delivery: &'a Delivery<C>,
    host: &'a Host,
) -> impl Future<Output = ()>
where
    M: Settle,
    C: BuildBatchContext<M> + MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    // Not an `async fn`: a frame of its own would sit between the caller and the settling for
    // nothing.
    settle_lent_batch(batch, result, subscription, delivery, host, lent_nothing())
}

/// Warns where the handler returned a different number of outcomes than the batch has elements:
/// an unmatched delivery is retried, and an outcome past the last delivery is dropped.
///
/// A handler body never gets here with a wrong length: that panics under the panic policy.
#[inline]
fn check_outcome_count(results: &BatchVec<HandlerOutcome>, expected: usize, subscription: &str) {
    if results.len() != expected {
        error!(
            target: "ruststream::dispatch",
            subscription = %subscription,
            expected,
            returned = results.len(),
            "per-element outcome count does not match the batch; \
             retrying the unmatched remainder",
        );
    }
}

/// What the harness records of the values a batch lent its handler, one per accepted delivery
/// in order: empty where the batch lent none, and nothing at all outside the `testing` feature.
#[cfg(feature = "testing")]
pub(crate) type LentValues = BatchVec<RecordedValue>;

/// See the `testing` counterpart: without the harness there is nothing to record. A unit struct
/// rather than `()`, so a form that lends nothing hands it on as a value like any other.
#[cfg(not(feature = "testing"))]
#[derive(Debug)]
pub(crate) struct LentValues;

/// The record of a batch that lent its handler no values.
#[cfg(feature = "testing")]
pub(crate) const fn lent_nothing() -> LentValues {
    BatchVec::new()
}

/// See the `testing` counterpart.
#[cfg(not(feature = "testing"))]
pub(crate) const fn lent_nothing() -> LentValues {
    LentValues
}

/// [`settle_batch`] for a batch that lent its handler the values its deliveries carry: the
/// harness records each value beside the delivery it belongs to.
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
// One function applies the three shapes of a batch result, and the lint counts the code of the
// build without `alloc` beside the rest; a helper per shape would add a frame to the chain of
// futures, which the recursion limit of an app counts.
#[allow(clippy::cognitive_complexity)]
pub(crate) async fn settle_lent_batch<M, C, Host>(
    batch: &mut Collected<M>,
    result: &mut BatchResult,
    subscription: &str,
    delivery: &Delivery<C>,
    host: &Host,
    lent: LentValues,
) where
    M: Settle,
    C: BuildBatchContext<M> + MaybeSendSync + 'static,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    // Every batch form funnels its batch through here, which is the one place that knows both
    // the deliveries and the settlements they got; the harness reads the batch off it.
    #[cfg(feature = "testing")]
    {
        batch.log = Some(BatchLog::of(batch.deliveries.iter(), lent));
    }
    #[cfg(not(feature = "testing"))]
    let LentValues = lent;
    let accepted = batch.deliveries.len();
    #[cfg(feature = "testing")]
    let log = &mut batch.log;
    match result {
        BatchResult::Uniform(outcome) => {
            let (status, after, error) = mem::replace(outcome, HandlerOutcome::ack()).into_parts();
            if let Some(error) = error {
                // The one uniform outcome fans out: each element settles by the status and owns
                // a share of the `.error`, which runs for a copy the runtime fails to publish
                // for it; the `.error` runs once with every failure, and the continuation once
                // when at least one publish succeeded, both after the last element's publish is
                // reported (at-most-once, like the per-element ones).
                let mut own = HandlerOutcome::from(status).error_hook(error);
                if let Some(after) = after {
                    own = own.and_after_boxed(after);
                }
                let mut fan = UniformFan::new(own, accepted);
                // Where the mount gathers the outcome, each element carries a part of the
                // `.error`; otherwise the last element carries it.
                #[cfg(not(ruststream_alloc))]
                fan.gather(host, accepted).await;
                let last = accepted.saturating_sub(1);
                let mut settling = Settling::new(&mut batch.deliveries, &mut batch.aside);
                let mut index = 0;
                while let Some(slot) = settling.next() {
                    #[cfg(feature = "testing")]
                    mark(log, status);
                    #[cfg(ruststream_alloc)]
                    let own = fan.element(index == last);
                    #[cfg(not(ruststream_alloc))]
                    let own = fan.slot(index == last);
                    index += 1;
                    settle_slot!(slot, own, subscription, delivery, host);
                }
            } else {
                let mut settling = Settling::new(&mut batch.deliveries, &mut batch.aside);
                while let Some(slot) = settling.next() {
                    #[cfg(feature = "testing")]
                    mark(log, status);
                    settle_outcome(slot, status, subscription, delivery, host, C::build).await;
                }
                // The one uniform continuation runs after the whole batch is settled, on the
                // tracked set so a graceful shutdown drains it (at-most-once, like the
                // per-element ones below).
                if let Some(after) = after {
                    detach_continuation!(host, after);
                }
            }
        }
        BatchResult::PerElement(results) => {
            check_outcome_count(results, accepted, subscription);
            // A uniform outcome the macro fanned out leaves its `.error` on the last element
            // for the mount's fan, which then carries it for every element.
            #[cfg(not(ruststream_alloc))]
            let mut parts = share_error(results, accepted, host).await;
            let mut results = results.drain(..);
            let mut settling = Settling::new(&mut batch.deliveries, &mut batch.aside);
            while let Some(slot) = settling.next() {
                // An unmatched message gets retried: an extra redelivery beats losing it.
                let result = results.next().unwrap_or_else(HandlerOutcome::retry);
                #[cfg(feature = "testing")]
                mark(log, result.outcome());
                #[cfg(ruststream_alloc)]
                settle_element!(slot, result, subscription, delivery, host);
                #[cfg(not(ruststream_alloc))]
                {
                    let element = Element::of(result, &mut parts);
                    settle_slot!(slot, element, subscription, delivery, host);
                }
            }
        }
    }
    #[cfg(feature = "testing")]
    if let Some(log) = batch.log.take() {
        log.record(subscription, false);
    }
}

/// Hands the `.error` a uniform outcome shares between its elements, which the macro left on the
/// last one, to the mount's fan. The index of the first element's part when the fan took it.
#[cfg(not(ruststream_alloc))]
// `Send` exactly where the runner's host is.
#[allow(clippy::future_not_send)]
async fn share_error<Host: HostDetach>(
    results: &mut BatchVec<HandlerOutcome>,
    elements: usize,
    host: &Host,
) -> Option<usize> {
    let gatherer = host.kept().and_then(KeptCopies::fan)?;
    let (error, after) = results.last_mut().and_then(HandlerOutcome::take_shared)?;
    gatherer.begin(error, after, elements).await;
    Some(0)
}

/// Marks the next element of the log under way with its settlement.
#[cfg(feature = "testing")]
fn mark(log: &mut Option<BatchLog>, status: HandlerResult) {
    if let Some(log) = log {
        log.settled(status);
    }
}

/// The batch a settle is applying, captured for the harness: the payloads before the
/// deliveries are consumed, then one settlement per element as it is applied.
///
/// The settlements are what release the harness's in-flight count, and the record is only
/// complete once the last of them is applied - so the log holds a count of its own for as long
/// as it lives, and a quiescence wait cannot return between the final settle and the record.
#[cfg(feature = "testing")]
pub(super) struct BatchLog {
    deliveries: Bookkept<BatchVec<Delivered>>,
    settled: usize,
    _pending: PendingRecord,
}

#[cfg(feature = "testing")]
impl BatchLog {
    pub(super) fn of<'m, M: Settle + 'm>(
        accepted: impl IntoIterator<Item = &'m M>,
        lent: LentValues,
    ) -> Self {
        let mut lent = lent.into_iter();
        Self {
            deliveries: harness_section(|| {
                Bookkept::new(
                    accepted
                        .into_iter()
                        .map(|msg| Delivered {
                            raw: Bytes::copy_from_slice(msg.payload()),
                            value: lent.next(),
                            settle: None,
                        })
                        .collect(),
                )
            }),
            settled: 0,
            _pending: PendingRecord::new(),
        }
    }

    fn settled(&mut self, status: HandlerResult) {
        if let Some(one) = self.deliveries.get_mut(self.settled) {
            one.settle = Some(status);
        }
        self.settled += 1;
    }

    /// Marks the last `left` elements, the ones an interrupted settling had still to settle,
    /// with what the panic policy settles them by.
    pub(super) fn interrupted(&mut self, left: usize, outcome: Option<HandlerResult>) {
        // The element being settled was marked before its settle. Where the broker had taken it
        // by the panic, it is not in the tail and its settlement never completed.
        if let Some(last) = self
            .settled
            .checked_sub(1)
            .and_then(|at| self.deliveries.get_mut(at))
        {
            last.settle = None;
        }
        let from = self.deliveries.len().saturating_sub(left);
        for one in self.deliveries.iter_mut().skip(from) {
            one.settle = outcome;
        }
    }

    pub(super) fn record(self, subscription: &str, panicked: bool) {
        coordinator::record_batch(subscription, self.deliveries.into_inner(), panicked);
    }
}

#[cfg(all(test, feature = "testing", feature = "json"))]
mod tests {
    use alloc::vec::Vec;

    use super::{BatchLog, lent_nothing};
    use crate::handler::HandlerResult;
    use crate::testkit::unreadable::Unreadable;

    /// The element whose settle the panic cut off was marked before it: where the broker had
    /// taken it, it is not in the tail, and it must not read as settled.
    #[test]
    fn an_interrupted_log_unmarks_the_settle_that_never_completed() {
        let deliveries = [b"1", b"2", b"3"].map(|payload| Unreadable::new(payload));
        let mut log = BatchLog::of(&deliveries, lent_nothing());
        log.settled(HandlerResult::Ack);
        log.settled(HandlerResult::Ack);

        log.interrupted(1, Some(HandlerResult::retry()));

        let settles: Vec<_> = log.deliveries.iter().map(|one| one.settle).collect();
        assert_eq!(
            settles,
            [Some(HandlerResult::Ack), None, Some(HandlerResult::retry())]
        );
    }
}
