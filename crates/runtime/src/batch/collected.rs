//! The batch a worker holds as its deliveries collected, in storage that outlives the handler's
//! future: what a panic leaves there is still settled.

use core::fmt;
#[cfg(not(ruststream_alloc))]
use core::mem;

#[cfg(any(feature = "std", feature = "testing"))]
use ruststream_core::MaybeSend;
use ruststream_core::{BatchSlot, MaybeSendSync};

#[cfg(feature = "testing")]
use super::LentValues;
use super::TakenBatch;
#[cfg(feature = "testing")]
use super::lent_nothing;
#[cfg(feature = "testing")]
use super::settle::BatchLog;
#[cfg(feature = "testing")]
use crate::IncomingMessage;
use crate::batch::{BatchVec, Gather};
#[cfg(any(feature = "std", feature = "testing"))]
use crate::context::Context;
use crate::dispatch::{Delivery, Slot, settle_outcome};
#[cfg(any(feature = "std", feature = "testing"))]
use crate::failure::FailurePolicy;
use crate::handler::HandlerResult;
#[cfg(any(feature = "std", feature = "testing"))]
use crate::host::SendHost;
use crate::host::{HostDetach, PrepareKept};
use crate::redelivery::RetryCopies;
#[cfg(feature = "testing")]
use crate::testing::coordinator::note_refused;
use crate::{BuildBatchContext, Settle};

/// The deliveries of one batch, taken out of the broker's slot.
#[doc(hidden)]
pub struct Collected<M> {
    /// What the broker handed over; the accepted ones alone once the refused are set aside.
    pub(super) deliveries: BatchVec<M>,
    /// The index and settlement of each element the decode policy settles, not set aside yet.
    pub(super) refused: BatchVec<(usize, HandlerResult)>,
    /// Deliveries out of `deliveries` and not settled: `Some` is the element's own settlement
    /// (the decode policy), `None` is one an interrupted settling left, which the panic policy
    /// settles.
    pub(super) aside: BatchVec<(Slot<M>, Option<HandlerResult>)>,
    /// The harness's log of a settling under way.
    #[cfg(feature = "testing")]
    pub(super) log: Option<BatchLog>,
    /// Whether the harness was told of the refused elements of this batch.
    #[cfg(feature = "testing")]
    noted: bool,
}

impl<M> fmt::Debug for Collected<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Collected").finish_non_exhaustive()
    }
}

impl<M> From<BatchVec<M>> for Collected<M> {
    fn from(deliveries: BatchVec<M>) -> Self {
        Self {
            deliveries,
            refused: BatchVec::new(),
            aside: BatchVec::new(),
            #[cfg(feature = "testing")]
            log: None,
            #[cfg(feature = "testing")]
            noted: false,
        }
    }
}

impl<M> Collected<M> {
    /// Room for batches of `size`.
    pub(crate) fn with_room(size: usize) -> Self {
        Self::from(<BatchVec<M> as Gather<M>>::with_room(size))
    }

    /// Takes the next batch out of the broker's slot.
    pub(crate) fn load<Slot>(&mut self, slot: &mut Slot)
    where
        Slot: BatchSlot<Message = M>,
    {
        self.clear();
        slot.hand_over(&mut self.deliveries);
    }

    /// Whether no delivery is left to settle: each was refused, or the slot held none.
    pub(crate) fn is_empty(&self) -> bool {
        self.deliveries.is_empty()
    }

    /// Empties every field, dropping what was not settled.
    pub(super) fn clear(&mut self) {
        self.deliveries.clear();
        self.refused.clear();
        self.aside.clear();
        #[cfg(feature = "testing")]
        {
            self.log = None;
            self.noted = false;
        }
    }

    /// Moves each refused delivery aside with its settlement, leaving the accepted ones
    /// contiguous, in order, in the room they had.
    pub(super) fn set_aside(&mut self) {
        if self.refused.is_empty() {
            return;
        }
        let (deliveries, refused, aside) =
            (&mut self.deliveries, &mut self.refused, &mut self.aside);
        // Both walks go in the order of the batch, so a cursor over `refused` is enough.
        let mut cursor = refused.iter().peekable();
        let mut index = 0;
        let mut own = |_: &M| {
            let at = index;
            index += 1;
            cursor
                .next_if(|&&(refused, _)| refused == at)
                .map(|&(_, outcome)| outcome)
        };
        #[cfg(ruststream_alloc)]
        {
            let extracted = deliveries.extract_if(.., |msg| own(msg).is_some());
            // The extracted deliveries are the refused ones, in the order `refused` lists them.
            for (msg, &(_, outcome)) in extracted.zip(refused.iter()) {
                aside.put((Slot::new(msg), Some(outcome)));
            }
        }
        // A fixed buffer has no in-place extraction: it is taken whole and refilled.
        #[cfg(not(ruststream_alloc))]
        for msg in mem::take(deliveries) {
            match own(&msg) {
                Some(outcome) => aside.put((Slot::new(msg), Some(outcome))),
                None => deliveries.put(msg),
            }
        }
        refused.clear();
    }

    /// Settles what was set aside with a settlement of its own, in place: a panic here leaves the
    /// rest in their slots.
    // `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
    #[allow(clippy::future_not_send)]
    pub(super) async fn settle_aside<C, Host>(
        &mut self,
        name: &str,
        delivery: &Delivery<C>,
        host: &Host,
    ) where
        M: Settle,
        C: BuildBatchContext<M> + MaybeSendSync + 'static,
        Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
    {
        #[cfg(feature = "testing")]
        self.note_refused();
        for (slot, own) in &mut self.aside {
            if let Some(outcome) = *own {
                settle_outcome(slot, outcome, name, delivery, host, C::build).await;
            }
        }
        self.aside.clear();
    }
}

#[cfg(any(feature = "std", feature = "testing"))]
impl<M> Collected<M> {
    /// How many messages the panic policy is left to settle.
    pub(super) fn left(&self) -> usize {
        self.deliveries.len()
            + self
                .aside
                .iter()
                .filter(|(slot, own)| own.is_none() && slot.is_filled())
                .count()
    }

    /// Settles what a panic left: each element set aside by its own settlement, or by `outcome`,
    /// then the deliveries by `outcome`. With no `outcome` (fail-fast) nothing is settled. The
    /// batch is empty afterwards either way, and the harness has its record.
    // `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
    #[allow(clippy::future_not_send)]
    pub(super) async fn settle_panicked<C, Host>(
        &mut self,
        outcome: Option<HandlerResult>,
        #[cfg(feature = "testing")] lent: LentValues,
        name: &str,
        delivery: &Delivery<C>,
        host: &Host,
    ) where
        M: Settle,
        C: BuildBatchContext<M> + MaybeSendSync + 'static,
        Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
    {
        // The log copies the payloads, so it is built before anything is consumed.
        #[cfg(feature = "testing")]
        self.note_refused();
        #[cfg(feature = "testing")]
        let log = {
            let to_settle = self.left();
            let mut log = self.log.take().or_else(|| {
                (!self.deliveries.is_empty()).then(|| BatchLog::of(self.deliveries.iter(), lent))
            });
            if let Some(log) = log.as_mut() {
                log.interrupted(to_settle, outcome);
            }
            log
        };
        if let Some(outcome) = outcome {
            for (slot, own) in &mut self.aside {
                if slot.is_filled() {
                    let outcome = own.unwrap_or(outcome);
                    settle_outcome(slot, outcome, name, delivery, host, C::build).await;
                }
            }
            for msg in self.deliveries.drain(..) {
                let slot = &mut Slot::new(msg);
                settle_outcome(slot, outcome, name, delivery, host, C::build).await;
            }
        }
        self.clear();
        #[cfg(feature = "testing")]
        if let Some(log) = log {
            log.record(name, true);
        }
    }
}

#[cfg(feature = "testing")]
impl<M: IncomingMessage> Collected<M> {
    /// Tells the harness how many elements were set aside with a settlement of their own: the
    /// handler never gets them, so no record of the batch holds them, and a live settle counts
    /// them as handled by this note. Once per batch.
    fn note_refused(&mut self) {
        if self.noted {
            return;
        }
        self.noted = true;
        note_refused(
            self.aside
                .iter()
                .filter(|(_, own)| own.is_some())
                .map(|(slot, _)| slot.get().payload()),
        );
    }
}

impl<M, C> TakenBatch<C> for Collected<M>
where
    M: Settle,
    C: BuildBatchContext<M> + MaybeSendSync + 'static,
{
    fn context(&self) -> Option<C> {
        self.deliveries.first().map(C::build)
    }

    fn discard(&mut self) {
        self.clear();
    }

    #[cfg(any(feature = "std", feature = "testing"))]
    fn recover<S>(&mut self, _decode: FailurePolicy, _ctx: &Context<'_, C, S>) -> usize {
        self.set_aside();
        self.left()
    }

    #[cfg(any(feature = "std", feature = "testing"))]
    fn settle_left<'a, Host>(
        &'a mut self,
        outcome: Option<HandlerResult>,
        name: &'a str,
        delivery: &'a Delivery<C>,
        host: &'a Host,
    ) -> impl Future<Output = ()> + MaybeSend
    where
        Host: SendHost<C>,
    {
        self.settle_panicked(
            outcome,
            #[cfg(feature = "testing")]
            lent_nothing(),
            name,
            delivery,
            host,
        )
    }
}

#[cfg(all(test, feature = "testing", feature = "json"))]
mod tests {
    use ruststream::memory::MemoryBroker;

    use super::*;
    use crate::testing::coordinator::{Coordinator, HarnessScope, in_harness_scope};
    use crate::testkit::batch::{publish_payloads, pull_batch};
    use crate::{Broker, Name, SubscriptionSource};

    // An interrupted settling leaves refused elements in their slots, and the panic path reads
    // them again: the harness is told of each once.
    #[tokio::test]
    async fn a_refused_element_is_noted_once() {
        let broker = MemoryBroker::new();
        let connected = broker.clone().connect().await.expect("connect");
        let mut subscriber = Name::new("orders")
            .subscribe(&connected)
            .await
            .expect("subscribe");
        publish_payloads(&broker, "orders", &[b"refused", b"accepted"]).await;
        let mut batch = Collected::from(pull_batch(&mut subscriber).await);
        batch.refused.put((0, HandlerResult::drop()));
        batch.set_aside();
        let coordinator = Coordinator::new(16);
        let scope = HarnessScope::new(coordinator.clone(), 0, 0);

        in_harness_scope(Some(scope), async {
            batch.note_refused();
            batch.note_refused();
        })
        .await;

        assert_eq!(coordinator.refused_bodies(0), [b"refused".as_slice()]);
    }
}
