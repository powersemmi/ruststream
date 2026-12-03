//! The batch adapter of the carried lane: the broker's batch lends its values as one slice, and
//! the handler reads that slice where it lies.
//!
//! The batch stays whole while the body runs, because the slice is borrowed from it, so its
//! context is built from the batch itself and its deliveries are taken out of it only after the
//! body returned. The value at index `i` belongs to the `i`-th delivery; a delivery past the end
//! of the slice carries no value and settles by the decode-failure policy.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::mem;
use core::num::NonZeroUsize;
#[cfg(feature = "testing")]
use ruststream_core::__alloc::bytes::Bytes;
use ruststream_core::{BatchSlot, MaybeSend, MaybeSendSync};

use ruststream_core::diag::{error, warn};

use crate::batch::{BatchVec, Gather};
use crate::{
    BatchSubscriber, BuildBatchContext, CarriesBatch, ConnectedBroker, Settle, SubscriptionSource,
};

use super::super::context::Context;
use super::super::dispatch::{Slot, settle_outcome};
use super::super::failure::FailurePolicy;
use super::super::host::SendHost;
use super::lane::RoomStep;
#[cfg(feature = "otel")]
use super::record_batch_size;
use super::{
    BatchHandler, LentValues, TakenBatch, lent_nothing, rejection, reported, settle_lent_batch,
};
#[cfg(feature = "testing")]
use crate::testing::coordinator::Delivered;
#[cfg(feature = "testing")]
use crate::testing::coordinator::RecordedValue;

/// A subscription whose batches lend a slice of `T`: what a handler taking `&[T]` on the carried
/// lane asks of the subscription it mounts on.
///
/// It names the subscription rather than its batch type, so mounting such a handler on a
/// subscription whose batches lend nothing is an error about the subscription the mount site
/// wrote.
#[diagnostic::on_unimplemented(
    message = "the subscription `{Self}` does not lend batches of `{T}`",
    label = "a `&[{T}]` handler reads the values this subscription's batches hold",
    note = "mount it on a subscription whose batches implement `CarriesBatch<{T}>`"
)]
pub trait SourceCarriesBatch<T, Conn> {
    /// The subscription's batch type.
    type Batch;

    /// The value one batch lends, `T` itself, read through the batch's own
    /// [`CarriesBatch::Item`]: the witness a carried mount reads its output through.
    type Item;

    /// The values one batch lends.
    fn lend(batch: &Self::Batch) -> &[T];
}

// As for the single lane: the batch type's own `CarriesBatch` is the machinery of the check, and
// the trait's message names the subscription and the type.
#[diagnostic::do_not_recommend]
impl<T, Conn, Src> SourceCarriesBatch<T, Conn> for Src
where
    Conn: ConnectedBroker,
    Src: SubscriptionSource<Conn>,
    Src::Subscriber: BatchSubscriber,
    <Src::Subscriber as BatchSubscriber>::Batch: CarriesBatch<T>,
{
    type Batch = <Src::Subscriber as BatchSubscriber>::Batch;
    type Item = <<Src::Subscriber as BatchSubscriber>::Batch as CarriesBatch<T>>::Item;

    fn lend(batch: &Self::Batch) -> &[T] {
        batch.carried()
    }
}

/// The lane a carried batch rides: the subscription, the connected broker and the value type.
type Lane<Src, Conn, T> = PhantomData<fn() -> (Src, Conn, T)>;

/// The batch as the carried adapter takes it: whole, because its values are lent from it while
/// the body runs. A worker keeps one for good: the runtime's slot and this one trade places for
/// each batch, and the batch hands its deliveries over to the vector beside it only once the body
/// is done.
#[doc(hidden)]
pub struct Lent<Src, Conn, Batch, M, T> {
    batch: Batch,
    /// The deliveries the batch handed over, while they settle.
    deliveries: BatchVec<M>,
    /// The copies of the lent values the harness records, made once while a harness watches.
    recorded: LentValues,
    _lane: Lane<Src, Conn, T>,
}

impl<Src, Conn, Batch, M, T> fmt::Debug for Lent<Src, Conn, Batch, M, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lent").finish_non_exhaustive()
    }
}

impl<Src, Conn, Batch, M, T, C> TakenBatch<C> for Lent<Src, Conn, Batch, M, T>
where
    Src: SourceCarriesBatch<T, Conn, Batch = Batch>,
    Batch: BatchSlot<Message = M>,
    M: MaybeSend,
    T: Clone + MaybeSendSync + 'static,
    C: BuildBatchContext<Batch>,
{
    fn context(&self) -> Option<C> {
        Some(C::build(&self.batch))
    }

    // The deliveries are unread until the body returns, so a panic leaves the lent values to
    // stand for them. The settlement records the same copies, so a value is cloned once.
    #[cfg(feature = "testing")]
    fn unsettled(&mut self) -> BatchVec<Delivered> {
        self.recorded = Src::lend(&self.batch)
            .iter()
            .map(|value| -> RecordedValue { RecordedValue::of(value) })
            .collect();
        self.recorded
            .iter()
            .map(|value| Delivered {
                raw: Bytes::new(),
                value: Some(value.clone()),
                settle: None,
            })
            .collect()
    }

    fn discard(&mut self) {
        self.deliveries.clear();
        self.batch.hand_over(&mut self.deliveries);
        self.deliveries.clear();
        self.recorded = lent_nothing();
    }
}

/// The batch adapter of the carried lane, over the subscription `Src` of the connected broker
/// `Conn`: no codec runs and nothing is copied; the body reads the slice the broker's batch
/// holds.
///
/// `Room` is what the adapter keeps for the body until the batch is settled, as on
/// [`DeserializedBatch`](super::DeserializedBatch).
pub struct CarriedBatch<Src, Conn, T, Inner, Room = ()> {
    inner: Inner,
    decode: FailurePolicy,
    _lane: Lane<Src, Conn, T>,
    _room: PhantomData<fn() -> Room>,
}

impl<Src, Conn, T, Inner, Room> CarriedBatch<Src, Conn, T, Inner, Room> {
    /// Builds the adapter over the batch handler, like
    /// [`DeserializedBatch::over`](super::DeserializedBatch::over).
    #[must_use]
    pub(crate) fn over(inner: Inner) -> Self {
        Self {
            inner,
            decode: FailurePolicy::Drop,
            _lane: PhantomData,
            _room: PhantomData,
        }
    }

    /// Sets the policy applied to a delivery that carries no value.
    #[must_use]
    pub(crate) fn with_decode(mut self, decode: FailurePolicy) -> Self {
        self.decode = decode;
        self
    }
}

impl<Src, Conn, T, Inner, Room> fmt::Debug for CarriedBatch<Src, Conn, T, Inner, Room> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CarriedBatch")
            .field("decode", &self.decode)
            .finish_non_exhaustive()
    }
}

impl<Src, Conn, Batch, M, T, Inner, Room, C, S> BatchHandler<Batch, C, S>
    for CarriedBatch<Src, Conn, T, Inner, Room>
where
    Src: SourceCarriesBatch<T, Conn, Batch = Batch>,
    Batch: BatchSlot<Message = M>,
    M: Settle,
    T: Clone + MaybeSendSync + 'static,
    Inner: MaybeSendSync,
    Room: RoomStep<Inner, T, C, S>,
    C: BuildBatchContext<Batch> + BuildBatchContext<M> + MaybeSendSync + 'static,
    S: MaybeSendSync,
{
    type Scratch = ();
    type Taken = Lent<Src, Conn, Batch, M, T>;

    fn taken(size: NonZeroUsize) -> Self::Taken {
        Lent {
            batch: Batch::with_capacity(size),
            deliveries: BatchVec::with_room(size.get()),
            recorded: lent_nothing(),
            _lane: PhantomData,
        }
    }

    // The slot comes back as the batch the last call emptied, ready to be filled again.
    fn load(taken: &mut Self::Taken, slot: &mut Batch) {
        mem::swap(&mut taken.batch, slot);
    }

    async fn handle_batch<Host: SendHost<C>>(
        &self,
        taken: &mut Self::Taken,
        _scratch: &mut (),
        ctx: &mut Context<'_, C, S>,
        host: &Host,
    ) {
        let subscription = ctx.subscription();
        let delivery = ctx.delivery();
        let values = Src::lend(&taken.batch);
        let lent = values.len();
        let mut held = Room::held();
        // A batch that lends nothing never reaches the body, as a batch that decodes to nothing
        // never does on the other lanes.
        let result = if lent == 0 {
            None
        } else {
            #[cfg(feature = "otel")]
            record_batch_size(delivery.destination(subscription), lent);
            Some(Room::step(&self.inner, values, &mut held, ctx).await)
        };
        let recorded = mem::replace(&mut taken.recorded, lent_nothing());
        taken.batch.hand_over(&mut taken.deliveries);
        let deliveries = &mut taken.deliveries;
        if deliveries.len() < lent {
            error!(
                target: "ruststream::dispatch",
                subscription = %subscription,
                message_type = type_name::<T>(),
                lent,
                delivered = deliveries.len(),
                "the batch lent more values than it delivered; the values past its last delivery \
                 have nothing to settle",
            );
        }
        // Deliveries past the end of the slice carry no value: they settle by the decode policy,
        // the way a single delivery without one does. One its broker could not read is among
        // them, and is logged for the error the broker reported.
        let gone = if deliveries.len() > lent {
            deliveries.drain(lent..).collect()
        } else {
            BatchVec::new()
        };
        for msg in gone {
            let outcome = reported(&msg, type_name::<T>(), self.decode, ctx).unwrap_or_else(|| {
                warn!(
                    target: "ruststream::dispatch",
                    subscription = %subscription,
                    message_type = type_name::<T>(),
                    "the delivery carries no value",
                );
                rejection(
                    &format_args!("the delivery carries no `{}`", type_name::<T>()),
                    "batch delivery carries no value",
                    self.decode,
                    ctx,
                )
            });
            settle_outcome(
                &mut Slot::new(msg),
                outcome,
                subscription,
                delivery,
                host,
                <C as BuildBatchContext<M>>::build,
            )
            .await;
        }
        if let Some(mut result) = result {
            settle_lent_batch(
                deliveries,
                &mut result,
                subscription,
                delivery,
                host,
                recorded,
            )
            .await;
        }
        Room::after(&mut held).await;
    }
}
