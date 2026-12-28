//! One arena entry as a runtime-neutral body sees it: either runner's slot, picked by marker.
//!
//! A `#[subscriber]` body that publishes is one function for both runners. It is generic over
//! each of its entries and bounds it with [`SlotEntry`], whose capability is the local family's
//! (`Wire: Publisher`), which every `Publisher` satisfies. The multi-thread runner's mount
//! then asks the body's future to be `Send` at the concrete entries it wired, where the compiler
//! sees through every publish the body makes.

use core::marker::PhantomData;
use core::ops::Deref;

use crate::codec::ActiveCodec as Codec;
use crate::publish::{Admits, QueueOf, SlotOf, TransactionScope, TypedTransaction};
use crate::publish::{
    HeadersUnset, KeepsPlaces, KeptPlaces, MessageBody, OutPipeline, PublishBuilder, PublishSink,
    ReadsResponses, SlotResponseCodec,
};
use crate::slot::{ContainsMessage, OutSlot, PublishedThrough, SlotPublisher};
use crate::{
    FitsLayers, MaybeSendSync, OutgoingDestination, OwnedTransactions, Publisher, Requester,
    TransactionalPublisher,
};

use super::arena::Outs;
use super::entry::{Slot, SlotEncoding};

/// An arena entry of either runner, as a runtime-neutral body holds it: a window onto the live
/// value the slot's policy paired.
pub trait SlotEntry<M, Body = ()>: Deref<Target = Self::Wire> {
    /// The live value the slot's policy paired.
    type Wire;
}

impl<M, W, E, Pipe, Body> SlotEntry<M, Body> for Slot<M, W, E, Pipe, Body> {
    type Wire = W;
}

/// An entry whose publish sink is a borrow of the entry itself, which is what lets a body generic
/// over its entry prove its publish future `Send` where the `tokio` feature is on.
#[doc(hidden)]
pub trait MaybeSendSink<M, Body = ()>:
    'static + for<'sink> SlotPublish<M, Body, Sink<'sink> = KeptPlaces<'sink, Self>>
{
}

impl<Entry, M, Body> MaybeSendSink<M, Body> for Entry where
    Entry: 'static + for<'sink> SlotPublish<M, Body, Sink<'sink> = KeptPlaces<'sink, Entry>>
{
}

/// An entry whose live value publishes: the slot itself publishes through its path, and
/// [`message`](Self::message) starts a typed publish over the slot's codec and dictionary.
pub trait SlotPublish<M, Body = ()>:
    SlotEntry<M, Body, Wire: Publisher>
    + Publisher<Options = <<Self as SlotEntry<M, Body>>::Wire as Publisher>::Options>
    + KeepsPlaces
    + ReadsResponses
{
    /// The codec typed publishes through the slot encode with.
    type Enc: SlotEncoding;
    /// The sink a publish through the slot travels.
    type Sink<'a>: PublishSink<Options = <Self::Wire as Publisher>::Options>
    where
        Self: 'a;

    /// Starts a typed publish through the slot.
    fn message<'a, T, Index>(
        &'a self,
        value: &'a T,
    ) -> PublishBuilder<Self::Sink<'a>, MessageBody<'a, T>, &'a Self::Enc, HeadersUnset, T::Form>
    where
        Body: ContainsMessage<T, Index>,
        T: OutgoingDestination + PublishedThrough<M>;
}

// The layers are matched with the queue here, on the bound every publishing body has, and not on
// `OutPipeline<W>`: a slot value may be no `Publisher` (partitioned transactions of a broker), and
// code bounding `OutPipeline` alone must keep compiling.
impl<M, W, E, Pipe, Body> SlotPublish<M, Body> for Slot<M, W, E, Pipe, Body>
where
    M: OutSlot,
    W: Publisher,
    E: SlotEncoding + MaybeSendSync,
    Pipe: OutPipeline<W> + SlotResponseCodec<E, ResponseCodec: SlotEncoding>,
    QueueOf<W, SlotOf<M>>: FitsLayers<<Pipe as OutPipeline<W>>::Layers>,
{
    type Enc = E;
    type Sink<'a>
        = KeptPlaces<'a, Self>
    where
        Self: 'a;

    fn message<'a, T, Index>(
        &'a self,
        value: &'a T,
    ) -> PublishBuilder<KeptPlaces<'a, Self>, MessageBody<'a, T>, &'a E, HeadersUnset, T::Form>
    where
        Body: ContainsMessage<T, Index>,
        T: OutgoingDestination + PublishedThrough<M>,
    {
        Self::message(self, value)
    }
}

/// Everything a body asks of an entry it publishes through, as one bound.
///
/// A generated handler writes it once per slot, in argument position, so the slot is no parameter a
/// mount site has to name. The entry is a `Publisher` and `Clone`, and it may go into a
/// continuation: the bounds that takes are the per-feature ones, `Send` where `tokio` is on.
#[doc(hidden)]
pub trait PublishingEntry<M, Body = ()>:
    SlotPublish<M, Body, Enc: MaybeSendSync> + Clone + 'static + MaybeSendSync + MaybeSendSink<M, Body>
{
}

impl<Entry, M, Body> PublishingEntry<M, Body> for Entry where
    Entry: SlotPublish<M, Body, Enc: MaybeSendSync>
        + Clone
        + 'static
        + MaybeSendSync
        + MaybeSendSink<M, Body>
{
}

/// A [`PublishingEntry`] that sends requests: a sent request keeps a codec to read its response
/// with, and may go on to a task of the body's own.
#[doc(hidden)]
pub trait RequestingEntry<M, Body = ()>:
    PublishingEntry<M, Body> + ReadsResponses<ResponseCodec: 'static + MaybeSendSync>
{
}

impl<Entry, M, Body> RequestingEntry<M, Body> for Entry where
    Entry: PublishingEntry<M, Body> + ReadsResponses<ResponseCodec: 'static + MaybeSendSync>
{
}

/// An entry whose live value sends requests, with the responses read by `ResponseCodec`: what a
/// parameter `Out<impl Requester<ResponseCodec>, M>` comes to.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "the handler reads the responses of the slot `{M}` with `{ResponseCodec}`, and its \
               mount site with another codec",
    label = "this handler is mounted with another codec for its responses",
    note = "the slot is mounted as `{Self}`",
    note = "name `{ResponseCodec}` where the slot is mounted: `.out({M}, ..).response_codec(..)`; \
            or bound the slot `Out<impl Requester, {M}>`, which takes the codec of the mount site"
)]
pub trait SlotResponsesIn<M, Body, ResponseCodec>:
    ReadsResponses<ResponseCodec = ResponseCodec> + Requester<ResponseCodec>
{
}

// A mount site with another codec is told so by the note of the trait, not by the projection that
// did not match.
#[diagnostic::do_not_recommend]
impl<M, W, E, Pipe, Body, ResponseCodec> SlotResponsesIn<M, Body, ResponseCodec>
    for Slot<M, W, E, Pipe, Body>
where
    Self: ReadsResponses<ResponseCodec = ResponseCodec> + Requester<ResponseCodec>,
{
}

/// The position of an entry in the arena tuple, for [`Outs::slot`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct AnyOutPos<const N: usize>;

/// Picks the entry of marker `M` out of an arena tuple, whichever runner built it.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this arena has no `{M}` slot",
    note = "the body's `Out` parameters list the slots it may publish through; check the marker"
)]
pub trait SelectEntry<M, I> {
    /// The picked entry.
    type Picked;
    /// Borrows the picked entry.
    fn pick_entry(&self) -> &Self::Picked;
}

macro_rules! impl_select_entry {
    ($(($($before:ident,)* @ $pos:literal $(, $after:ident)*))+) => {$(
        impl<M, Body, Entry $(, $before)* $(, $after)*> SelectEntry<M, (AnyOutPos<$pos>, Body)>
            for ($($before,)* Entry, $($after,)*)
        where
            Entry: SlotEntry<M, Body>,
        {
            type Picked = Entry;

            fn pick_entry(&self) -> &Entry {
                #[allow(non_snake_case)]
                let ($($before,)* picked, $($after,)*) = self;
                $(let _ = $before;)*
                $(let _ = $after;)*
                picked
            }
        }
    )+};
}

impl_select_entry! {
    (@ 0)
    (@ 0, A1)
    (A0, @ 1)
    (@ 0, A1, A2)
    (A0, @ 1, A2)
    (A0, A1, @ 2)
}

impl<E> Outs<E> {
    /// The entry of `marker`, as a runtime-neutral body reaches it.
    #[doc(hidden)]
    #[allow(clippy::needless_pass_by_value)]
    pub fn slot<M, I>(&self, marker: M) -> &<E as SelectEntry<M, I>>::Picked
    where
        E: SelectEntry<M, I>,
    {
        let _ = marker;
        self.entries().pick_entry()
    }
}

/// The transaction openers of a slot whose wire is transactional: the multi-thread runner's.
#[doc(hidden)]
pub trait SlotTransactions<M: 'static, Body = ()>:
    SlotPublish<M, Body, Wire: 'static, Enc: 'static>
{
    /// Opens a broker-side transaction scope over the slot's wire.
    #[allow(clippy::type_complexity)] // the scope's own type, which the body never names
    fn begin(
        &self,
    ) -> impl Future<
        Output = Result<
            TransactionScope<'_, SlotPublisher<Self::Wire, M>, &'_ Self::Enc, SlotAdmit<M, Body>>,
            <Self::Wire as Publisher>::Error,
        >,
    >
    where
        Self::Wire: TransactionalPublisher;

    /// Opens an owned transaction over the slot's wire, typed by the slot's dictionary.
    #[allow(clippy::type_complexity)]
    fn transaction(
        &self,
    ) -> impl Future<
        Output = Result<
            TypedTransaction<
                <Self::Wire as OwnedTransactions>::Transaction,
                &'_ Self::Enc,
                SlotAdmit<M, Body>,
            >,
            <Self::Wire as Publisher>::Error,
        >,
    >
    where
        Self::Wire: OwnedTransactions;
}

impl<M, W, E, Pipe, Body> SlotTransactions<M, Body> for Slot<M, W, E, Pipe, Body>
where
    M: OutSlot + 'static,
    W: Publisher + 'static,
    E: Codec + MaybeSendSync + 'static,
    Pipe: OutPipeline<W> + SlotResponseCodec<E, ResponseCodec: SlotEncoding>,
    QueueOf<W, SlotOf<M>>: FitsLayers<<Pipe as OutPipeline<W>>::Layers>,
{
    fn begin(
        &self,
    ) -> impl Future<
        Output = Result<
            TransactionScope<'_, SlotPublisher<W, M>, &'_ E, SlotAdmit<M, Body>>,
            W::Error,
        >,
    >
    where
        W: TransactionalPublisher,
    {
        let (wired, codec) = self.parts();
        TransactionScope::open(wired, codec)
    }

    fn transaction(
        &self,
    ) -> impl Future<
        Output = Result<TypedTransaction<W::Transaction, &'_ E, SlotAdmit<M, Body>>, W::Error>,
    >
    where
        W: OwnedTransactions,
    {
        let (wired, codec) = self.parts();
        TypedTransaction::open(wired, codec)
    }
}

/// What a transaction opened through [`SlotTransactions`] admits: the marker's dictionary,
/// narrowed by the parameter's declared set, as the slot's own typed publish.
#[doc(hidden)]
#[derive(Debug)]
pub struct SlotAdmit<M, Body>(PhantomData<fn() -> (M, Body)>);

impl<M, Body, T, Index> Admits<T, Index> for SlotAdmit<M, Body>
where
    T: PublishedThrough<M>,
    Body: ContainsMessage<T, Index>,
{
}
