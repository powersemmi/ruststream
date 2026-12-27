//! The live reply sink: a byte publisher paired with a codec and its transform stacks.

use core::fmt;
use ruststream_core::MaybeSync;

#[cfg(feature = "std")]
use futures::lock::Mutex;
use serde::Serialize;

use super::{
    BatchPublishTransform, BatchTransformIdentity, ForReply, Outgoing, PublishContext,
    PublishTransform, PublishTransformIdentity, SendThrough,
};
use crate::codec::{ActiveCodec as Codec, Encoding};
use crate::lifecycle::BoxError;
use crate::publish_failure::Refusal;
use crate::{HeaderSet, PayloadForm, Publisher};
use ruststream_core::Places;

/// A byte [`Publisher`](crate::Publisher) paired with a [`Codec`] and a static [`PublishTransform`] stack: what a
/// reply wiring becomes once the broker connects.
///
/// It carries *how* a reply is encoded and the per-publisher transforms, while *where* it goes
/// (the destination name) is supplied per send - so one live stack serves handlers replying to
/// different names. Machinery behind
/// [`ReplyWiring`](super::ReplyWiring): the mount site builds the wiring, the runtime pairs it
/// into this, and the dispatch publishes through it.
pub struct TypedPublisher<P, C, PL = PublishTransformIdentity, BL = BatchTransformIdentity> {
    // The reply wirings and the transaction scopes publish through these directly, so they are
    // visible across the publish modules and nowhere else.
    pub(super) publisher: P,
    pub(super) codec: C,
    layers: PL,
    batch_layers: BL,
}

impl<P, C, PL, BL> TypedPublisher<P, C, PL, BL> {
    /// The live stack a paired wiring produces.
    pub(crate) const fn live(publisher: P, codec: C, layers: PL, batch_layers: BL) -> Self {
        Self {
            publisher,
            codec,
            layers,
            batch_layers,
        }
    }

    /// The codec this publisher encodes replies with.
    pub(crate) const fn codec(&self) -> &C {
        &self.codec
    }
}

#[cfg(all(test, feature = "json"))]
impl<P, C> TypedPublisher<P, C, PublishTransformIdentity, BatchTransformIdentity> {
    /// The live stack of a wiring that named a codec and no transforms. The crate's own dispatch
    /// tests drive this shape directly, without a mount site to build it for them.
    pub(crate) const fn with_codec(publisher: P, codec: C) -> Self {
        Self::live(
            publisher,
            codec,
            PublishTransformIdentity,
            BatchTransformIdentity,
        )
    }
}

// Written over the contract trait, so one body serves either runner: a runner that
// knows its leaf is a `Publisher` and its pipeline a `PublishPipeline` proves these futures
// `Send` through the forwarding impls.
#[allow(clippy::future_not_send)]
impl<P: Publisher, C: Codec, PL, BL> TypedPublisher<P, C, PL, BL> {
    /// The message a reply starts from: `name` and the encoded `payload` over the publisher's
    /// own base ([`Publisher::base_headers`](crate::Publisher::base_headers)).
    ///
    /// A reply never passes the publish builder, so this is where the base reaches it, in the same
    /// order the builder uses: the handle's headers first, whatever the reply itself names written
    /// over them. A publisher with no base yields the empty map a reply always started from, so
    /// nothing is cloned on the path every broker publisher takes today.
    fn outgoing<'n>(
        &self,
        name: &'n str,
        payload: <P::Payload as PayloadForm>::Form<'n>,
    ) -> Outgoing<'n> {
        let headers = self
            .publisher
            .base_headers()
            .cloned()
            .unwrap_or_else(HeaderSet::new);
        <P::Payload as PayloadForm>::rebuilt(name.into(), payload, headers)
    }

    /// Hands `apply` the context of a reply to `name`, copied to state the envelope only where a
    /// transform reads it: a publisher that picks by name looks it up.
    fn answering<Cx>(
        &self,
        reads_envelope: bool,
        name: &str,
        cx: &PublishContext<'_, Cx>,
        apply: impl FnOnce(&PublishContext<'_, Cx>),
    ) {
        if reads_envelope {
            apply(&cx.answering(self.publisher.carries_headers(name)));
        } else {
            apply(cx);
        }
    }

    /// Encodes `value`, applies the static transforms (reading the originating delivery through
    /// `cx`), then publishes to `name` through `pipeline`. A refused reply moves into one of
    /// `places`.
    pub(crate) async fn publish<'e, 'p, T: Serialize + MaybeSync, Cx, PP>(
        &self,
        name: &'e str,
        value: &T,
        pipeline: &PP,
        cx: &PublishContext<'_, Cx>,
        encode: <P::Payload as PayloadForm>::Encode<'e>,
        places: Places<'p>,
    ) -> Result<(), Refusal<'p>>
    where
        PL: PublishTransform<ForReply<Cx>, P::Options>,
        BL: MaybeSync,
        Cx: MaybeSync,
        PP: SendThrough<P>,
    {
        let payload =
            <P::Payload as PayloadForm>::encoded(&Encoding::new(&self.codec, value), encode)
                .map_err(|err| Refusal::new(BoxError::from(err)))?;
        let mut out = self.outgoing(name, payload);
        // A reply has no call site to adjust the broker's per-message settings, so the position
        // starts at the publish policy's own and only a transform fills it.
        let mut options = None;
        self.answering(self.layers.reads_envelope(), name, cx, |cx| {
            self.layers.apply(&mut out, &mut options, cx);
        });
        let sent = pipeline
            .send_through(&mut out, &self.publisher, options.as_ref())
            .await;
        // A refusal leaves the message that was sent in `out`, transforms applied.
        sent.map_err(|err| Refusal::of(err, &mut out, places).sent_to(name, out.name()))
    }

    /// Like [`publish`](Self::publish), but the reply is a typed-headers pair: the contract
    /// serializes into the outgoing headers before the transforms run, and the body encodes
    /// through the reply codec.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn publish_pair<
        'e,
        'p,
        Hd: Serialize + MaybeSync,
        T: Serialize + MaybeSync,
        Cx,
        PP,
    >(
        &self,
        name: &'e str,
        headers: &Hd,
        value: &T,
        pipeline: &PP,
        cx: &PublishContext<'_, Cx>,
        encode: <P::Payload as PayloadForm>::Encode<'e>,
        places: Places<'p>,
    ) -> Result<(), Refusal<'p>>
    where
        PL: PublishTransform<ForReply<Cx>, P::Options>,
        BL: MaybeSync,
        Cx: MaybeSync,
        PP: SendThrough<P>,
    {
        let payload =
            <P::Payload as PayloadForm>::encoded(&Encoding::new(&self.codec, value), encode)
                .map_err(|err| Refusal::new(BoxError::from(err)))?;
        let mut out = self.outgoing(name, payload);
        out.headers_mut()
            .insert_typed(headers)
            .map_err(|err| Refusal::new(BoxError::from(err)))?;
        let mut options = None;
        self.answering(self.layers.reads_envelope(), name, cx, |cx| {
            self.layers.apply(&mut out, &mut options, cx);
        });
        let sent = pipeline
            .send_through(&mut out, &self.publisher, options.as_ref())
            .await;
        // A refusal leaves the message that was sent in `out`, transforms applied.
        sent.map_err(|err| Refusal::of(err, &mut out, places).sent_to(name, out.name()))
    }

    /// Like [`publish`](Self::publish), but applies the batch-only [`BatchPublishTransform`] stack
    /// instead of the per-message [`PublishTransform`] one. Used per reply on the batch path: the
    /// per-message transforms do not run for batched replies (a transform wanted on both paths is
    /// added to each, reusing it on the batch side with [`for_batch`]).
    pub(crate) async fn publish_batched<'e, 'p, T: Serialize + MaybeSync, Cx, PP>(
        &self,
        name: &'e str,
        value: &T,
        pipeline: &PP,
        cx: &PublishContext<'_, Cx>,
        encode: <P::Payload as PayloadForm>::Encode<'e>,
        places: Places<'p>,
    ) -> Result<(), Refusal<'p>>
    where
        PL: MaybeSync,
        BL: BatchPublishTransform<Cx, P::Options>,
        Cx: MaybeSync,
        PP: SendThrough<P>,
    {
        let payload =
            <P::Payload as PayloadForm>::encoded(&Encoding::new(&self.codec, value), encode)
                .map_err(|err| Refusal::new(BoxError::from(err)))?;
        let mut out = self.outgoing(name, payload);
        let mut options = None;
        self.answering(self.batch_layers.reads_envelope(), name, cx, |cx| {
            self.batch_layers.apply(&mut out, &mut options, cx);
        });
        let sent = pipeline
            .send_through(&mut out, &self.publisher, options.as_ref())
            .await;
        // A refusal leaves the message that was sent in `out`, transforms applied.
        sent.map_err(|err| Refusal::of(err, &mut out, places).sent_to(name, out.name()))
    }
}

impl<P, C, PL, BL> fmt::Debug for TypedPublisher<P, C, PL, BL> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedPublisher").finish_non_exhaustive()
    }
}

/// A [`TypedPublisher`] whose batch replies are published inside one broker transaction.
///
/// What a `.transactional()` wiring pairs into. Per batch, the runtime begins a transaction,
/// publishes every reply, then commits before the incoming batch is acked; any failure aborts the
/// transaction and the batch is retried, so replies are never half-visible.
///
/// A broker's publisher has one open transaction at a time, so batches that reach it together
/// (a pool runs several) take their turns: each waits for the transaction before it to end.
pub struct Transactional<P, C, PL = PublishTransformIdentity, BL = BatchTransformIdentity> {
    pub(super) inner: TypedPublisher<P, C, PL, BL>,
    // Held from begin to commit or abort. Only a runner with a pool of batches has a second
    // batch to wait; the `std` runners are the ones with a lock to wait on.
    #[cfg(feature = "std")]
    pub(super) turn: Mutex<()>,
}

impl<P, C, PL, BL> Transactional<P, C, PL, BL> {
    /// The live transactional sink a paired wiring produces.
    pub(crate) fn live(inner: TypedPublisher<P, C, PL, BL>) -> Self {
        Self {
            inner,
            #[cfg(feature = "std")]
            turn: Mutex::new(()),
        }
    }
}

impl<P, C, PL, BL> fmt::Debug for Transactional<P, C, PL, BL> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transactional").finish_non_exhaustive()
    }
}
