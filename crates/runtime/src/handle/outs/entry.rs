//! One arena entry: the wired live value of a marker with its publish path, the typed
//! operations each publisher capability offers on it, and the [`OutEntry`] bound a body states.

// The shared body serves the local contract, whose futures carry no Send.
#![allow(clippy::future_not_send)]

#[cfg(ruststream_alloc)]
use alloc::collections::BTreeSet;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::ops::Deref;
use core::time::Duration;
use ruststream_core::{Handover, MaybeSend, MaybeSendSync, MaybeSync, PlaceRoom, Places};

use crate::codec::ActiveCodec as Codec;
#[cfg(ruststream_alloc)]
use crate::inject::SlotPairError;
use crate::inject::{FromStartup, ResolveError};
#[cfg(ruststream_alloc)]
use crate::metadata::OutgoingMessageMetadata;
use crate::publish::{
    Admits, HeadersUnset, KeepsPlaces, KeptPlaces, LeftOut, MessageBody, MountResponseCodec,
    OutPipeline, PublishBuilder, PublishIdentity, Publishes, ReadsResponses, RequestLeaf,
    SinkOutcome, SinkRefusal, SlotPending, SlotResponseCodec, TransactionScope, TypedTransaction,
    message_of,
};
use crate::slot::{ContainsMessage, OutMessages, OutSlot, PublishedThrough, SlotPublisher};
#[cfg(feature = "testing")]
use crate::testing::coordinator::{Anchor, Origin, paired, publishing_to};
use crate::{
    Connected, FromFramework, HeaderSet, OutgoingDestination, OutgoingFor, OwnedTransactions,
    PublishMessageError, PublishOutcome, PublishPolicy, Publisher, Requester,
    TransactionalPublisher,
};
// The slot forwards the deprecated trait too.
#[allow(deprecated)]
use crate::RequestReply;

/// One arena entry: the wired live value of the marker `M`, plus the publish path the include
/// site gave it - its encode codec and the pipeline every message leaving the slot travels.
///
/// The wired value is the bound policy's [`Live`](crate::PublishPolicy::Live) form, and the
/// entry is a transparent window onto it: `Deref` reaches every method the live value offers -
/// the broker capability vocabulary ([`TransactionalPublisher`](crate::TransactionalPublisher),
/// [`OwnedTransactions`](crate::OwnedTransactions), [`Requester`](crate::Requester)) and
/// any broker-defined capability trait alike, so a body pins the entry to the broker's concrete
/// live type (or bounds [`OutEntry::Wire`] with the broker's trait) and calls it directly. Under
/// each of the core capability bounds the entry also offers that capability's typed form -
/// [`message`](Self::message), [`begin`](Self::begin), [`transaction`](Self::transaction) - over
/// the include site's codec and the marker's dictionary.
///
/// A body does not normally spell this type out: it names one parameter per marker and bounds it
/// with [`OutEntry`], which projects `W`, `E` and `Pipe` so a mount the body never sees cannot
/// change its signature. Spelling the entry is for pinning it to a concrete live value.
///
/// `Pipe` is that publish path: the publish layers of the app
/// ([`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
/// for a handler included in a broker scope, or of the router it is registered on
/// ([`Router::publish_layer`](crate::Router::publish_layer)), with the slot's
/// `.transform(..)` steps composed on top. It is [`PublishIdentity`] - nothing in the way, the
/// bare leaf call - until a mount site names either.
///
/// Autoderef carries a method call, not a trait bound: a helper written as `fn f<L: Routes>(l:
/// &L)` rejects the entry a body holds. A broker crate that wants such helpers - or bodies
/// generic over its capability - adds one blanket impl next to its trait,
/// `impl<M, W: Routes, E, Pipe, Body> Routes for Slot<M, W, E, Pipe, Body>`, delegating through
/// this `Deref`.
///
/// `Body` is the entry's declared message set, `()` (any dictionary type) unless the
/// `#[subscriber]` parameter's third `Out` position narrows it;
/// [`message`](Slot::message) checks it at compile time (see
/// [`ContainsMessage`](crate::ContainsMessage)).
pub struct Slot<M, W, E, Pipe = PublishIdentity, Body = ()> {
    wired: SlotPublisher<W, M>,
    codec: E,
    pipeline: Pipe,
    // Where a refused publish of the slot keeps the message it hands back, without `alloc`. One
    // place serves the subscription's workers: a refusal holds it only while it travels up the
    // publish that made it, and the publish reads it out before it returns.
    places: PlaceRoom<1>,
    _declared: PhantomData<fn() -> Body>,
    /// The broker the slot's publisher was paired against, which its publishes go to, whatever
    /// broker the handler holding it consumes from.
    #[cfg(feature = "testing")]
    origin: Origin,
    /// The harness the entry was cloned under, which records the publishes of a clone that
    /// outlives the handler's call.
    #[cfg(feature = "testing")]
    anchor: Anchor,
}

/// A clone is another handle on the same wired value, as the publisher's own clone is: a body
/// moves one into a continuation (`Out<impl Publisher>`).
impl<M, W: Clone, E: Clone, Pipe: Clone, Body> Clone for Slot<M, W, E, Pipe, Body> {
    fn clone(&self) -> Self {
        Self {
            wired: SlotPublisher::new(self.wired.inner().clone()),
            codec: self.codec.clone(),
            pipeline: self.pipeline.clone(),
            // A clone is another handle on the publisher, with a place of its own.
            places: PlaceRoom::new(),
            _declared: PhantomData,
            #[cfg(feature = "testing")]
            origin: self.origin,
            #[cfg(feature = "testing")]
            anchor: self.anchor.current_or(),
        }
    }
}

impl<M, W, E, Pipe, Body> fmt::Debug for Slot<M, W, E, Pipe, Body> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slot").finish_non_exhaustive()
    }
}

// The transparent window: the wired live value's whole surface (broker-defined capability
// traits included) is reachable without any grafting machinery. Calls that resolve on the
// entry itself (its typed operations, the delegated core capabilities) travel the slot's
// publish path and keep its test-capture attribution; calls reaching the live value through
// this `Deref` leave through the unwrapped value and bypass both, like a settled owned
// transaction's buffer.
/// What a slot's codec position must be for the slot to publish: a codec where the build has a
/// default codec, and the bare position otherwise.
///
/// A slot mounted with no codec takes the default codec where the build has one, so its codec
/// position is always a codec there. A build with no default codec mounts a slot over
/// [`UnnamedCodec`](crate::UnnamedCodec), which publishes the types that carry their own bytes; a
/// value that needs encoding names the missing codec where it is published. The codec requirement
/// sits on that operation and not on the slot. Machinery; never named in user code.
#[cfg(ruststream_default_codec)]
#[doc(hidden)]
pub trait SlotEncoding: Codec {}

#[cfg(ruststream_default_codec)]
impl<Enc: Codec> SlotEncoding for Enc {}

/// See the codec form: without a default codec the position is only a value to carry.
#[cfg(not(ruststream_default_codec))]
#[doc(hidden)]
pub trait SlotEncoding: Clone {}

#[cfg(not(ruststream_default_codec))]
impl<Enc: Clone> SlotEncoding for Enc {}

impl<M, W, E, Pipe, Body> Deref for Slot<M, W, E, Pipe, Body> {
    type Target = W;

    fn deref(&self) -> &W {
        self.wired.inner()
    }
}

// A transaction opened on an entry admits exactly what the entry's own typed publish admits:
// the marker's dictionary, narrowed by the parameter's declared set. No bound on `W` or `E`:
// a body generic over the entry knows neither, and the gate must resolve for it.
impl<M, W, E, Pipe, Body, T, Index> Admits<T, Index> for Slot<M, W, E, Pipe, Body>
where
    T: PublishedThrough<M>,
    Body: ContainsMessage<T, Index>,
{
}

impl<M: OutSlot, W: Publisher, E: SlotEncoding + MaybeSendSync, Pipe: OutPipeline<W>, Body>
    Slot<M, W, E, Pipe, Body>
{
    /// Starts a typed publish through the slot, on the message type's own wire
    /// ([`MessageWire`](crate::MessageWire)): a `serde::Serialize` value encodes with
    /// the include site's codec, a [`Serialized`](crate::Serialized) one carries its
    /// bytes and they leave as they are. The
    /// message type has to be in the marker's `#[publishes(..)]` dictionary (see
    /// [`PublishedThrough`](crate::PublishedThrough)) and, when the entry carries a
    /// declared message set, in that set (see
    /// [`ContainsMessage`](crate::ContainsMessage)); everything else - the
    /// destination and the header contract - comes from the type's `#[derive(Outgoing)]`
    /// declaration, so the builder demands exactly the positions that declaration leaves open.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::runtime::{HandlerOutcome, Out};
    /// use ruststream::{FromFramework, Outgoing, OutSlot, Publisher, subscriber};
    /// use serde::{Deserialize, Serialize};
    /// # #[derive(serde::Deserialize)]
    /// # struct Event { id: u64 }
    ///
    /// #[derive(Serialize, Deserialize)]
    /// struct DoneMeta {
    ///     task_id: u64,
    /// }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "chunks.progress")]
    /// struct Progress {
    ///     percent: u8,
    /// }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "chunks.done", headers = DoneMeta)]
    /// struct ChunkDone {
    ///     output_key: String,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(ChunkDone, Progress)]
    /// struct Events;
    ///
    /// #[subscriber("chunks.raw")]
    /// async fn convert(
    ///     event: &Event,
    ///     Out(out): Out<impl Publisher, Events, (ChunkDone, Progress)>,
    /// ) -> HandlerOutcome {
    ///     // No headers contract on Progress: publish straight away.
    ///     if out.message(&Progress { percent: 100 }).publish().await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     // ChunkDone declares DoneMeta: with_headers is demanded by the contract.
    ///     let done = ChunkDone { output_key: format!("out/{}", event.id) };
    ///     let meta = DoneMeta { task_id: event.id };
    ///     if out.message(&done).with_headers(&meta).publish().await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// ```
    // The builder rides the entry itself, so a publish issued here travels the slot's publish
    // path - its transforms, then the publish layers - and is recorded against the slot by
    // the test harness on the way out.
    pub fn message<'a, T, Index>(
        &'a self,
        value: &'a T,
    ) -> PublishBuilder<KeptPlaces<'a, Self>, MessageBody<'a, T>, &'a E, HeadersUnset, T::Form>
    where
        Body: ContainsMessage<T, Index>,
        T: OutgoingDestination + PublishedThrough<M>,
    {
        // A refused publish of the slot keeps its message in the slot's place, so the publish
        // holds none of its own.
        message_of(KeptPlaces(self), value, &self.codec)
    }
}

// The transaction openers do not travel the slot's pipeline, but the entry they borrow crosses
// the await with them, so it still has to be shareable.
impl<M: OutSlot, W: TransactionalPublisher, E: MaybeSendSync, Pipe: MaybeSendSync, Body>
    Slot<M, W, E, Pipe, Body>
{
    /// Opens the entry's broker transaction and returns the [`TransactionScope`] that owns it:
    /// publishes go through the scope, and [`commit`](TransactionScope::commit) or
    /// [`abort`](TransactionScope::abort) consume it, so a commit without a begin, a second
    /// commit, or a publish after settling do not compile.
    ///
    /// This is the borrowed kind: the wired publisher carries at most one broker-side
    /// transaction, so one scope per entry is open at a time. The scope's typed entry admits
    /// what the slot's own does (the marker's dictionary, narrowed by the parameter's declared
    /// set), and publishes issued through it keep the slot's test-capture attribution. They go
    /// to the broker as they are: the scope opens on the attributed leaf, so the slot's
    /// transforms and the publish layers stay on the direct publish path (see
    /// [`TransactionScope`]).
    ///
    /// # Errors
    ///
    /// Returns the publisher's error when the broker refuses to start a transaction, or when
    /// one is already open on this handle.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::runtime::{HandlerOutcome, Out};
    /// use ruststream::{Outgoing, OutSlot, TransactionalPublisher, subscriber};
    /// use serde::Serialize;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "ledger.settled")]
    /// struct Settled {
    ///     id: u64,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(Settled)]
    /// struct Journal;
    ///
    /// #[subscriber("ledger.orders")]
    /// async fn settle(
    ///     order: &Order,
    ///     Out(journal): Out<impl TransactionalPublisher, Journal, Settled>,
    /// ) -> HandlerOutcome {
    ///     let Ok(scope) = journal.begin().await else {
    ///         return HandlerOutcome::retry();
    ///     };
    ///     if scope.message(&Settled { id: order.id }).publish().await.is_err() {
    ///         // Dropped, the scope would leave the transaction open on the broker.
    ///         let _ = scope.abort().await;
    ///         return HandlerOutcome::retry();
    ///     }
    ///     if scope.commit().await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// ```
    pub async fn begin(
        &self,
    ) -> Result<TransactionScope<'_, SlotPublisher<W, M>, &'_ E, Self>, W::Error> {
        TransactionScope::open(&self.wired, &self.codec).await
    }
}

impl<M: OutSlot, W: OwnedTransactions, E: MaybeSendSync, Pipe: MaybeSendSync, Body>
    Slot<M, W, E, Pipe, Body>
{
    /// Opens an independent, caller-owned broker transaction and returns the
    /// [`TypedTransaction`] that owns it: publishes buffer into the value, and
    /// [`commit`](TypedTransaction::commit) or [`abort`](TypedTransaction::abort) consume it.
    ///
    /// Every call opens its own transaction, so any number can be open on one entry at a time;
    /// the transaction's typed entry admits what the slot's own does. The buffer settles outside
    /// the slot, so its publishes land in the broker's publish log and are not attributed to the
    /// slot (the documented capture boundary).
    ///
    /// # Errors
    ///
    /// Returns the publisher's error when the broker refuses to open a transaction; pure
    /// client-buffer implementations are infallible in practice.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::runtime::{HandlerOutcome, Out};
    /// use ruststream::{Outgoing, OutSlot, OwnedTransactions, subscriber};
    /// use serde::Serialize;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "ledger.settled")]
    /// struct Settled {
    ///     id: u64,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(Settled)]
    /// struct Ledger;
    ///
    /// #[subscriber("ledger.orders")]
    /// async fn settle(
    ///     order: &Order,
    ///     Out(ledger): Out<impl OwnedTransactions, Ledger, Settled>,
    /// ) -> HandlerOutcome {
    ///     let Ok(mut txn) = ledger.transaction().await else {
    ///         return HandlerOutcome::retry();
    ///     };
    ///     if txn.message(&Settled { id: order.id }).publish().await.is_err()
    ///         || txn.commit().await.is_err()
    ///     {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// ```
    // Shares its name with `OwnedTransactions::transaction`, which the entry also implements:
    // the inherent typed form is what a body wants, and the raw one stays reachable through the
    // trait path.
    pub async fn transaction(
        &self,
    ) -> Result<TypedTransaction<W::Transaction, &'_ E, Self>, W::Error> {
        TypedTransaction::open(&self.wired, &self.codec).await
    }
}

// The broker capability vocabulary is also delegated on the entry itself (not only through
// Deref), so an entry passes into generic positions demanding the capability and a direct
// `publish` / `request` keeps the slot's test-capture attribution.
//

// `publish` is the one that travels the slot's publish path: the pipeline runs above the
// attributed leaf, so what the harness records and what the broker receives are the same
// stamped message. The transaction calls and the request round trip reach the leaf directly -
// the pipeline ends in a send, and neither of those is one - and report their errors in the
// entry's own error type.
impl<M: OutSlot, W: Publisher, E: Clone + MaybeSendSync, Pipe: OutPipeline<W>, Body> Publisher
    for Slot<M, W, E, Pipe, Body>
{
    // The slot is attribution, not policy: the payload travels in the wired publisher's own
    // form, so what a transform above it sees is what the broker will be handed.
    type Payload = W::Payload;
    type Error = Pipe::Error<W::Error>;
    // The slot is attribution, not policy: the broker's per-message settings are the wired
    // publisher's, which is what puts that broker's builder steps on this entry's `message(..)`.
    type Options = W::Options;

    // The borrowed outcome cannot outlive the call, and the message a transform rewrote into a
    // buffer of the call is not the caller's to read back, so no place is taken for it. The
    // typed publish of the slot goes through [`KeptPlaces`], which reports the whole message.
    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.publish_kept(msg, options, Places::none())
            .await
            .map_err(|refusal| PublishMessageError::new(refusal.into_error()))
    }

    // The owned answer: what a typed publish through the slot reports, the message a transform
    // rewrote included. Not an `async fn`: a frame of its own would sit between the publish and
    // its path for nothing, and move the path's outcome on the way out.
    fn publish_kept<'p>(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        places: Places<'p>,
    ) -> impl Future<Output = SinkOutcome<'p, Self::Error>> + MaybeSend {
        let publish = self.pipeline.send(&self.wired, msg, options, places);
        #[cfg(feature = "testing")]
        let publish = self.anchor.scoped(publishing_to(self.origin, publish));
        publish
    }

    fn base_headers(&self) -> Option<&HeaderSet> {
        self.wired.base_headers()
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.wired.carries_headers(destination)
    }
}

impl<M: OutSlot, W: Publisher, E: Clone + MaybeSendSync, Pipe: OutPipeline<W>, Body> KeepsPlaces
    for Slot<M, W, E, Pipe, Body>
{
    fn places(&self) -> Places<'_> {
        self.places.places()
    }
}

impl<M, W, E, Pipe, Body> ReadsResponses for Slot<M, W, E, Pipe, Body>
where
    Pipe: SlotResponseCodec<E, ResponseCodec: SlotEncoding>,
{
    type ResponseCodec = Pipe::ResponseCodec;

    fn response_codec(&self) -> &Self::ResponseCodec {
        self.pipeline.response_codec(&self.codec)
    }

    type ResponseOver<RequestCodec: Codec + 'static> = Pipe::ResponseOver<RequestCodec>;

    fn response_over<RequestCodec: Codec + 'static>(
        &self,
        codec: RequestCodec,
    ) -> Self::ResponseOver<RequestCodec> {
        self.pipeline.response_over(codec)
    }
}

impl<M: OutSlot, W: TransactionalPublisher, E: Clone + MaybeSendSync, Pipe: OutPipeline<W>, Body>
    TransactionalPublisher for Slot<M, W, E, Pipe, Body>
{
    async fn begin_transaction(&self) -> Result<(), Self::Error> {
        self.wired
            .begin_transaction()
            .await
            .map_err(Pipe::from_publish_error)
    }

    async fn commit(&self) -> Result<(), Self::Error> {
        self.wired.commit().await.map_err(Pipe::from_publish_error)
    }

    async fn abort(&self) -> Result<(), Self::Error> {
        self.wired.abort().await.map_err(Pipe::from_publish_error)
    }
}

impl<M: OutSlot, W: OwnedTransactions, E: Clone + MaybeSendSync, Pipe: OutPipeline<W>, Body>
    OwnedTransactions for Slot<M, W, E, Pipe, Body>
{
    type Transaction = W::Transaction;

    async fn transaction(&self) -> Result<Self::Transaction, Self::Error> {
        self.wired
            .transaction()
            .await
            .map_err(Pipe::from_publish_error)
    }
}

// A request is a publish that brings something back, so it travels the slot's publish path like
// one, down to a leaf that sends a request. One implementation for every codec a handler may name:
// the path says whether it is the one its mount site reads the responses with.
impl<M: OutSlot, W: Requester, E: Clone + MaybeSendSync, Pipe, Body, Named> Requester<Named>
    for Slot<M, W, E, Pipe, Body>
where
    Pipe: OutPipeline<W> + MountResponseCodec<E, Named>,
{
    type Pending = SlotPending<W::Pending, Self::Error>;

    async fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
        _by: FromFramework,
    ) -> Result<Self::Pending, Self::Error> {
        let sent = Handover::new();
        let leaf = RequestLeaf::new(&self.wired, timeout, &sent);
        // The outcome carries no message, so no place is taken for one.
        let sending = self.pipeline.send(&leaf, msg, options, Places::none());
        #[cfg(feature = "testing")]
        let sending = self.anchor.scoped(publishing_to(self.origin, sending));
        sending.await.map_err(SinkRefusal::into_error)?;
        let Some(sent) = sent.into_value() else {
            return Err(Pipe::withheld::<W::Error>()
                .expect("a publish path with no layer reaches the publisher"));
        };
        Ok(SlotPending::new(sent, Pipe::from_publish_error))
    }
}

// The deprecated round trip, for the services written before the builder's `.request()`.
#[allow(deprecated)]
impl<M: OutSlot, W: RequestReply, E: Clone + MaybeSendSync, Pipe: OutPipeline<W>, Body> RequestReply
    for Slot<M, W, E, Pipe, Body>
{
    type Reply = W::Reply;

    async fn request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        timeout: Duration,
    ) -> Result<Self::Reply, Self::Error> {
        let request = self.wired.request(msg, timeout);
        #[cfg(feature = "testing")]
        let request = self.anchor.scoped(publishing_to(self.origin, request));
        request.await.map_err(Pipe::from_publish_error)
    }
}

impl<M, W, E, Pipe, Body> Slot<M, W, E, Pipe, Body> {
    pub(super) const fn parts(&self) -> (&SlotPublisher<W, M>, &E) {
        (&self.wired, &self.codec)
    }

    /// Builds an entry over an already-paired live value, for the crate's own unit tests.
    #[cfg(all(test, feature = "json"))]
    pub(crate) fn wired(wired: W, codec: E, pipeline: Pipe) -> Self {
        Self {
            wired: SlotPublisher::new(wired),
            codec,
            pipeline,
            places: PlaceRoom::new(),
            _declared: PhantomData,
            #[cfg(feature = "testing")]
            origin: Origin::default(),
            #[cfg(feature = "testing")]
            anchor: Anchor::default(),
        }
    }
}

/// The attachment of a slot whose bound names a publishing capability, so its publisher is known
/// to be a `Publisher`. `Shape` says how the parameter declared its message set. Machinery;
/// written by `#[subscriber]` alone.
#[doc(hidden)]
#[derive(Debug)]
pub struct PublishingSlot<Attached, Shape> {
    attached: Attached,
    _shape: PhantomData<Shape>,
}

impl<Attached, Shape> PublishingSlot<Attached, Shape> {
    #[must_use]
    pub const fn new(attached: Attached) -> Self {
        Self {
            attached,
            _shape: PhantomData,
        }
    }
}

/// The parameter names one set, or none. Machinery.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct SetBody;

/// The parameter lists its message types inline. Machinery.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct ListedBody;

/// The dictionary entries of the message set a slot's parameter declared. A list is no
/// [`OutMessages`] set of its own, hence the `Shape`. Machinery.
#[doc(hidden)]
pub trait DeclaredBodies<M: OutSlot, Shape> {
    #[cfg(ruststream_alloc)]
    #[must_use]
    fn declared() -> Vec<OutgoingMessageMetadata>;

    #[cfg(not(ruststream_alloc))]
    fn declared_names(tell: &mut impl FnMut(&'static str));
}

impl<M: OutSlot, Set: OutMessages<M>> DeclaredBodies<M, SetBody> for Set {
    #[cfg(ruststream_alloc)]
    fn declared() -> Vec<OutgoingMessageMetadata> {
        Set::outgoing()
    }

    #[cfg(not(ruststream_alloc))]
    fn declared_names(tell: &mut impl FnMut(&'static str)) {
        Set::declared_names(tell);
    }
}

macro_rules! impl_listed_bodies {
    ($(($($body:ident),+))+) => {$(
        impl<M: OutSlot, $($body: OutMessages<M>),+> DeclaredBodies<M, ListedBody> for ($($body,)+) {
            #[cfg(ruststream_alloc)]
            fn declared() -> Vec<OutgoingMessageMetadata> {
                let mut declared = Vec::new();
                $(declared.extend($body::outgoing());)+
                declared
            }

            #[cfg(not(ruststream_alloc))]
            fn declared_names(tell: &mut impl FnMut(&'static str)) {
                $($body::declared_names(tell);)+
            }
        }
    )+};
}

// As many as an `Out` parameter may list inline.
impl_listed_bodies! {
    (A0)
    (A0, A1)
    (A0, A1, A2)
    (A0, A1, A2, A3)
}

/// The injected slot: pairs the marker's attached policy against the connected broker and
/// stores the live value under the include site's publish path (its encode codec and the
/// pipeline the mount composed). A failing pair surfaces at startup with the slot's name; an
/// unbound slot never gets this far (the include site does not compile).
impl<B, Sub, Policy, E, Pipe, M, Body> FromStartup<B, Sub, (Policy, E, Pipe)>
    for Slot<M, <Policy as PublishPolicy<Connected<B>>>::Live, E, Pipe, Body>
where
    B: crate::Broker,
    Sub: MaybeSync,
    Policy: PublishPolicy<Connected<B>> + MaybeSend,
    E: MaybeSend,
    Pipe: MaybeSend,
    M: OutSlot,
{
    async fn resolve(
        (policy, codec, pipeline): (Policy, E, Pipe),
        connected: &Connected<B>,
        _subscriber: &Sub,
        _subscription: &str,
    ) -> Result<Self, ResolveError> {
        let pairing = policy.pair(connected);
        #[cfg(feature = "testing")]
        let (live, origin) = paired(connected, pairing).await;
        #[cfg(not(feature = "testing"))]
        let live = pairing.await;
        #[cfg(ruststream_alloc)]
        let live = live.map_err(|source| SlotPairError {
            slot: M::NAME,
            source,
        })?;
        #[cfg(not(ruststream_alloc))]
        let live = live?;
        Ok(Self {
            wired: SlotPublisher::new(live),
            codec,
            pipeline,
            places: PlaceRoom::new(),
            _declared: PhantomData,
            #[cfg(feature = "testing")]
            origin,
            #[cfg(feature = "testing")]
            anchor: Anchor::default(),
        })
    }
}

// A hand-written `Handle` body names no capability to the macro, so only a `#[subscriber]` slot is
// told of its publish layers at startup; the first publish tells of the others, over a publisher
// without headers too.
impl<B, Sub, Policy, E, Pipe, M, Body, Shape>
    FromStartup<B, Sub, PublishingSlot<(Policy, E, Pipe), Shape>>
    for Slot<M, <Policy as PublishPolicy<Connected<B>>>::Live, E, Pipe, Body>
where
    B: crate::Broker,
    Sub: MaybeSync,
    Policy: PublishPolicy<Connected<B>> + MaybeSend,
    Policy::Live: Publisher,
    E: MaybeSend,
    Pipe: OutPipeline<Policy::Live> + MaybeSend,
    M: OutSlot,
    Body: DeclaredBodies<M, Shape>,
{
    async fn resolve(
        slot: PublishingSlot<(Policy, E, Pipe), Shape>,
        connected: &Connected<B>,
        subscriber: &Sub,
        subscription: &str,
    ) -> Result<Self, ResolveError> {
        let slot = <Self as FromStartup<B, Sub, (Policy, E, Pipe)>>::resolve(
            slot.attached,
            connected,
            subscriber,
            subscription,
        )
        .await?;
        slot.tell_left_out::<Shape>(subscription);
        Ok(slot)
    }
}

impl<M, W, E, Pipe, Body> Slot<M, W, E, Pipe, Body>
where
    M: OutSlot,
    W: Publisher,
    Pipe: OutPipeline<W>,
{
    /// Warns of the publish layers left out of what the slot publishes: one line for each
    /// destination startup knows, or one without a destination.
    fn tell_left_out<Shape>(&self, subscription: &str)
    where
        Body: DeclaredBodies<M, Shape>,
    {
        let tell = |destination: Option<&str>| {
            let left = LeftOut::new(subscription, Publishes::Slot(M::NAME), destination);
            self.pipeline.warn_slot_left_out(self.wired.inner(), left);
        };
        // A transform that names the destination leaves the declared names unused, and a template
        // or a name left to the caller is not known before the publish.
        #[cfg(ruststream_alloc)]
        {
            let declared = (!self.pipeline.names_destination())
                .then(<Body as DeclaredBodies<M, Shape>>::declared)
                .unwrap_or_default();
            let literal: BTreeSet<&str> = declared
                .iter()
                .filter(|message| message.parameters.is_empty() && !message.channel.is_empty())
                .map(|message| message.channel.as_ref())
                .collect();
            if !literal.is_empty() {
                for name in literal {
                    tell(Some(name));
                }
                return;
            }
        }
        #[cfg(not(ruststream_alloc))]
        if !self.pipeline.names_destination() {
            // No set to collect them in: a fixed array keeps a name two types share to one
            // line, for as many names as it holds.
            let mut told = [""; 8];
            let mut count = 0;
            <Body as DeclaredBodies<M, Shape>>::declared_names(&mut |name| {
                if told[..count].contains(&name) {
                    return;
                }
                if let Some(place) = told.get_mut(count) {
                    *place = name;
                    count += 1;
                }
                tell(Some(name));
            });
            // `count` stays zero only where no name is fixed.
            if count != 0 {
                return;
            }
        }
        tell(None);
    }
}

/// What one arena entry is, stated as the mount's choices rather than spelled out: the bound
/// marker `M`, and the wired value, codec and publish path the include site gave it.
///
/// This is how a body declares its arena. It names one type parameter per marker and bounds it
/// here, with the broker capability it needs on [`Wire`](Self::Wire) and nothing else:
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::prelude::*;
/// # #[derive(serde::Deserialize, schemars::JsonSchema)]
/// # struct Order { id: u64 }
/// # #[derive(serde::Serialize, schemars::JsonSchema)]
/// # struct Event { id: u64 }
/// # impl OutgoingDestination for Event { type Form = CallerName; }
/// # impl MessageHeaders for Event { type Contract = NoHeaders; }
/// # struct Audit;
/// # impl OutSlot for Audit { const NAME: &'static str = "Audit"; type Destination = Reads; }
/// # impl PublishedThrough<Audit> for Event {}
/// # struct Journal;
/// # impl OutSlot for Journal { const NAME: &'static str = "Journal"; type Destination = Reads; }
/// # impl PublishedThrough<Journal> for Event {}
///
/// struct Route;
///
/// impl<A, J> Handle<Order, (), Outs<(A, J)>> for Route
/// where
///     A: OutEntry<Audit, Wire: Publisher>,
///     J: OutEntry<Journal, Wire: TransactionalPublisher>,
/// {
///     async fn handle(
///         &self,
///         order: &Order,
///         outs: &Outs<(A, J)>,
///         _ctx: &mut Context<'_>,
///     ) -> Result<(), HandlerOutcome> {
///         let Ok(scope) = outs.get(Journal).begin().await else {
///             return Err(HandlerOutcome::retry());
///         };
///         let event = Event { id: order.id };
///         if scope.message(&event).to("journal").publish().await.is_err() {
///             // Dropped, the scope would leave the transaction open on the broker.
///             let _ = scope.abort().await;
///             return Err(HandlerOutcome::retry());
///         }
///         if scope.commit().await.is_err() {
///             return Err(HandlerOutcome::retry());
///         }
///         if outs
///             .get(Audit)
///             .message(&Event { id: order.id })
///             .to("audit")
///             .publish()
///             .await
///             .is_err()
///         {
///             return Err(HandlerOutcome::retry());
///         }
///         Ok(())
///     }
/// }
/// # }
/// ```
///
/// The three projections are the include site's business, so nothing the mount does reaches the
/// body's signature: a `.transform(..)` on the slot, a publish layer of the app
/// ([`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
/// or of the router, a `.codec(..)` override, or a
/// different broker behind the policy all land in [`Pipe`](Self::Pipe) and [`Enc`](Self::Enc)
/// and leave the `where` clause alone.
///
/// `Body` is the body's own declaration and not the mount's, which is why it is a parameter and
/// not a projection: it is the message set the entry's typed publish admits, `()` (whatever the
/// marker's `#[publishes(..)]` dictionary holds) unless a body narrows it, and a body that
/// publishes has to know it to name a type at all.
///
/// [`Outs::get`](super::Outs::get) hands back the entry itself, so
/// [`message`](Slot::message) / [`begin`](Slot::begin) / [`transaction`](Slot::transaction) and
/// the live value's own surface behind the entry's `Deref` read exactly as they do on a spelled-out arena.
// `Send + Sync` on the trait and on the wired value, rather than on every body's `where`: the
// arena is built once at startup and shared by reference across the subscription's worker tasks,
// so an entry that is not shareable never reaches a body in the first place.
pub trait OutEntry<M, Body = ()>: MaybeSendSync {
    /// The wired live value: the bound policy's [`Live`](crate::PublishPolicy::Live) form, which
    /// a body bounds with the broker capability it needs.
    type Wire: MaybeSendSync;

    /// The codec the entry's typed publishes encode with: the include site's own, or the one a
    /// `.codec(..)` named for this slot.
    type Enc: Codec;

    /// The codec that reads the responses to the entry's requests: the one `.response_codec(..)`
    /// names for this slot, and [`Enc`](Self::Enc) where it names none.
    ///
    /// A body leaves it open, or names it (`ResponseCodec = Registry`) where the response is a set
    /// whose variants the codec tells apart; a mount site that reads the responses with another
    /// codec then does not compile.
    type ResponseCodec: Codec;

    /// The publish path every message leaving the entry travels: the publish layers with
    /// the slot's `.transform(..)` steps composed on top. It is stated over the wired value,
    /// because a transform there writes that publisher's own per-message options.
    type Pipe: OutPipeline<Self::Wire>
        + SlotResponseCodec<Self::Enc, ResponseCodec = Self::ResponseCodec>;

    /// The entry behind the bound. Machinery: [`Outs::get`](super::Outs::get) resolves the concrete slot through
    /// it, and only a [`Slot`] can produce one.
    #[doc(hidden)]
    fn entry(&self) -> &Slot<M, Self::Wire, Self::Enc, Self::Pipe, Body>;
}

impl<M, W, E, Pipe, Body> OutEntry<M, Body> for Slot<M, W, E, Pipe, Body>
where
    W: MaybeSendSync,
    E: Codec,
    Pipe: OutPipeline<W> + SlotResponseCodec<E, ResponseCodec: Codec>,
{
    type Wire = W;
    type Enc = E;
    type ResponseCodec = Pipe::ResponseCodec;
    type Pipe = Pipe;

    fn entry(&self) -> &Self {
        self
    }
}
