//! The publish path of one [`Out`](crate::Out) slot: the mount site's per-slot transform
//! stack, then the publish layers the slot was bound under, then the slot's attributed leaf.
//!
//! A slot publish is issued by the handler body itself, so it never passes the dispatch that
//! carries a reply. The pieces here are what puts the same wiring on it anyway: the mount site's
//! `.out(marker, policy).transform(..)` steps compose into the same
//! [`PublishTransformStack`](super::PublishTransformStack) a reply uses, the stack is paired with
//! the slot it was named on and with that pipeline underneath it ([`SlotTransforms`],
//! composed by [`LowerOutTransforms`]), and the entry sends through the whole path
//! ([`OutPipeline`]). The layers are the app's
//! ([`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
//! for a handler included in a broker scope, and the router's
//! ([`Router::publish_layer`](crate::Router::publish_layer)) for one registered on a router. A
//! slot that names no transform and runs no layer keeps
//! [`PublishIdentity`] there, which sends the message straight to the leaf - the same call the
//! entry made before any of this existed.
//!
//! The transforms sit above the publish layers rather than among them because they are the
//! one publish stage that writes the broker's per-message options, and a
//! [`PublishLayer`](super::PublishLayer) is generic over the publisher it runs for, so it cannot
//! name an options type.

// The shared body serves the local contract, whose futures carry no Send.
#![allow(clippy::future_not_send)]

use core::error::Error as StdError;

use thiserror::Error;

use super::{
    DestinationUse, ForSlot, Names, NamesDestination, PublishIdentity, PublishLayer,
    PublishPipeline, PublishStack, PublishTransform, PublishTransformIdentity,
    PublishTransformStack, Reads, SinkOutcome, SinkRefusal, SlotContext, Withheld,
};
#[cfg(feature = "asyncapi")]
use crate::bindings::Bindings;
use crate::lifecycle::BoxError;
use crate::publish_failure::Refusal;
#[cfg(feature = "testing")]
use crate::testing::coordinator::PipelinePublish;
use crate::{
    ConnectedBroker, FromFramework, HeaderSet, MaybeSend, MaybeSendSync, OutgoingFor, PairError,
    PayloadForm, PublishOutcome, PublishPolicy, Publisher,
};
use ruststream_core::{EnvelopeKind, Places};

/// One slot's [`PublishTransform`] stack, paired with the slot it was named on (so the transforms
/// have their [`SlotContext`] to read) and with the publish path underneath it. Machinery; a
/// mount site's `.transform(..)` steps build the stack and the mount composes this.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct SlotTransforms<Stack, Pipeline> {
    slot: &'static str,
    stack: Stack,
    pipeline: Pipeline,
}

/// Lowers a slot's [`PublishTransform`] stack onto the publish pipeline under it, producing the
/// publish path the slot entry sends through. Machinery; never named in user code.
///
/// The empty stack lowers to that pipeline unchanged, so a slot that names no transform and runs
/// no publish layer keeps [`PublishIdentity`] and publishes with nothing in the way. A
/// non-empty stack wraps it, which is the reply path's order too: the mount
/// site's own transforms run first (closest to the encoded value), then the publish layers,
/// then the send.
#[doc(hidden)]
pub trait LowerOutTransforms<Pipeline> {
    /// The slot's composed publish path.
    type Out;

    /// Composes it, against the marker whose name the transforms read.
    fn lower(self, slot: &'static str, pipeline: Pipeline) -> Self::Out;
}

impl<Pipeline> LowerOutTransforms<Pipeline> for PublishTransformIdentity {
    type Out = Pipeline;

    fn lower(self, _slot: &'static str, pipeline: Pipeline) -> Pipeline {
        pipeline
    }
}

impl<Pipeline, Inner, Outer> LowerOutTransforms<Pipeline> for PublishTransformStack<Inner, Outer> {
    type Out = SlotTransforms<Self, Pipeline>;

    fn lower(self, slot: &'static str, pipeline: Pipeline) -> Self::Out {
        SlotTransforms {
            slot,
            stack: self,
            pipeline,
        }
    }
}

/// What one slot's transform stack declares about the destination, read against the live
/// publisher the slot publishes through.
///
/// The declaration is [`PublishTransform::Destination`], and a transform projects it per options
/// type, so the mount has to ask at the options of the publisher this slot actually has. An empty
/// stack answers [`Reads`] whatever it runs over, which is what lets a slot whose paired value is
/// not a publisher at all (a broker's producer cache, a shard router) mount as it always did.
/// Machinery; never named directly.
#[doc(hidden)]
pub trait SlotStackUse<Live> {
    /// The most the stack does to the destination.
    type Destination: DestinationUse;
}

impl<Live> SlotStackUse<Live> for PublishTransformIdentity {
    type Destination = Reads;
}

// Read off the local family's contract, which every `Publisher` meets through the blanket impl,
// so a slot of a publisher that is not `Send` takes the same transforms.
impl<Live: Publisher, Inner, Outer> SlotStackUse<Live> for PublishTransformStack<Inner, Outer>
where
    Self: PublishTransform<ForSlot, Live::Options>,
{
    type Destination = <Self as PublishTransform<ForSlot, Live::Options>>::Destination;
}

/// Narrows a slot's publish policy to what the transforms it carries leave intact. Machinery;
/// driven by the projected [`PublishTransform::Destination`] of the slot's whole stack.
///
/// A stack that only reads hands the policy back unchanged, so a slot with ordinary transforms
/// keeps every capability its broker offers. One that names the destination narrows the policy to
/// [`SendOnlyPolicy`]: a broker transaction, a caller-owned transaction and a request / reply round
/// trip all reach the broker without the slot's publish path, so their messages would go where that
/// transform never looked.
#[doc(hidden)]
pub trait NarrowToUse<Policy> {
    /// The policy the runtime pairs for this slot.
    type Out;

    /// Narrows it.
    fn narrow(policy: Policy) -> Self::Out;
}

impl<Policy> NarrowToUse<Policy> for Reads {
    type Out = Policy;

    fn narrow(policy: Policy) -> Policy {
        policy
    }
}

impl<Policy> NarrowToUse<Policy> for Names {
    type Out = SendOnlyPolicy<Policy>;

    fn narrow(policy: Policy) -> Self::Out {
        SendOnlyPolicy(policy)
    }
}

/// A slot's publish policy narrowed to plain sending: what a naming transform on the slot leaves
/// it with. Pure declaration, like the policy underneath.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default)]
pub struct SendOnlyPolicy<Policy>(Policy);

impl<CB: ConnectedBroker, Policy: PublishPolicy<CB> + MaybeSend> PublishPolicy<CB>
    for SendOnlyPolicy<Policy>
{
    type Live = NamedDestinationSend<Policy::Live>;

    async fn pair(self, connected: &CB) -> Result<Self::Live, PairError> {
        Ok(NamedDestinationSend(self.0.pair(connected).await?))
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        self.0.channel_bindings(channel)
    }

    #[cfg(feature = "asyncapi")]
    fn operation_bindings(&self, channel: &str) -> Bindings {
        self.0.operation_bindings(channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, channel: &str) -> Bindings {
        self.0.message_bindings(channel)
    }

    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        self.0.reply_address_location()
    }
}

/// The live value of a slot whose transform names the destination: the broker's publisher with
/// everything but plain sending taken away.
///
/// The transform names the destination on the slot's publish path, and only a plain publish
/// travels it. A broker transaction, a caller-owned transaction and a request / reply round trip
/// all reach the broker directly, so their messages would go where that transform never looked.
/// Rather than let that happen quietly, such a slot offers none of them: a handler whose `Out`
/// parameter asks for one fails to mount, naming the capability its slot does not have.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default)]
pub struct NamedDestinationSend<P>(P);

impl<P: Publisher> Publisher for NamedDestinationSend<P> {
    type Payload = P::Payload;
    type Error = P::Error;
    type Options = P::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.0.send(msg, options, by).await
    }

    fn base_headers(&self) -> Option<&HeaderSet> {
        self.0.base_headers()
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.0.carries_headers(destination)
    }
}

/// The publish path of one [`Out`](crate::Out) slot, as the entry sends through it.
///
/// A slot entry carries the path its mount site composed - the publish layers of the app
/// ([`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
/// or of the router the handler is registered on, with the slot's own
/// `.transform(..)` steps above them - and this is how a publish travels it. `W` is the slot's
/// wired live value, which is what fixes the broker's per-message options the transforms write.
/// It is implemented for exactly the three shapes a mount can compose: [`PublishIdentity`]
/// (nothing to run: the message goes straight to the leaf, with the leaf's own error),
/// [`PublishStack`] (the publish layers run, and its errors travel boxed as a
/// [`PipelinePublishError`], like every other message that goes through publish middleware) and
/// [`SlotTransforms`] (the slot's own transforms run first, over a copy of the call's options,
/// then whichever of the two is underneath).
///
/// A hand-written [`Handle`](crate::Handle) body generic over its slot entry names this
/// bound on the entry's pipeline parameter; nothing else does.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not the publish path of a slot over `{W}`",
    note = "a slot publishes through the pipeline of the app, or of the router that mounts it - \
            `PublishIdentity` with no `publish_layer` there, and the `PublishStack` those calls \
            build otherwise - with the `SlotTransforms` its `.transform(..)` steps composed above \
            it. A transform there writes the wired publisher's own `Publisher::Options`, so a \
            stack written for another broker's options is not this slot's path"
)]
pub trait OutPipeline<W>: MaybeSendSync + Clone {
    /// The error a publish through this path reports, over the leaf publisher's own error
    /// `E`: the leaf's error itself when nothing runs, a [`PipelinePublishError`] once a publish
    /// layer does.
    type Error<E: StdError + Send + Sync + 'static>: StdError + Send + Sync + 'static;

    // Why: a bound on a publisher's queue names these and never what wraps them, so over a broker
    // the caller did not name it asks exactly what `EnvelopeKind::Queue` promises.
    /// The publish layers of the path, without what wraps them. Machinery.
    #[doc(hidden)]
    type Layers;

    /// Reports a leaf-publisher error that did not travel this path (a transaction call, a
    /// request round trip) in the entry's error type.
    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> Self::Error<E>;

    /// The first publish layer on this path that needs headers.
    #[doc(hidden)]
    #[must_use]
    fn counts_on_headers(&self) -> Option<&'static str> {
        None
    }

    /// Whether a transform on this path names the destination itself.
    #[doc(hidden)]
    #[must_use]
    fn names_destination(&self) -> bool {
        false
    }

    /// The error of a request this path took and did not pass on to its leaf, or `None` for a
    /// path that always reaches it.
    #[doc(hidden)]
    #[must_use]
    fn withheld<E: StdError + Send + Sync + 'static>() -> Option<Self::Error<E>> {
        None
    }

    /// Sends one message through the path into `leaf`, the slot's attributed publisher, with
    /// the broker's per-message settings the call site adjusted. A refused message moves into
    /// one of `places`.
    fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> impl Future<Output = SinkOutcome<'p, Self::Error<P::Error>>> + MaybeSend
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>;
}

impl<W> OutPipeline<W> for PublishIdentity {
    type Layers = Self;
    type Error<E: StdError + Send + Sync + 'static> = E;

    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> E {
        err
    }

    // Nothing composed onto this slot: the publish is the leaf call it always was, with no
    // message rebuilt and no error rewrapped.
    async fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> SinkOutcome<'p, P::Error>
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>,
    {
        #[cfg(feature = "testing")]
        let recorded = PipelinePublish::capture(&msg, options);
        let sent = leaf
            .send(msg, options, FromFramework::__VALUE)
            .await
            .map_err(|failed| SinkRefusal::returned::<W::Payload>(failed, places));
        #[cfg(feature = "testing")]
        if sent.is_ok() {
            recorded.sent().await;
        }
        sent
    }
}

impl<W, Head: PublishLayer + Clone, Tail: PublishPipeline + Clone> OutPipeline<W>
    for PublishStack<Head, Tail>
{
    type Layers = Self;
    type Error<E: StdError + Send + Sync + 'static> = PipelinePublishError;

    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> PipelinePublishError {
        PipelinePublishError(BoxError::from(err))
    }

    // A layer may answer for the message without calling the rest of the pipeline.
    fn withheld<E: StdError + Send + Sync + 'static>() -> Option<PipelinePublishError> {
        Some(PipelinePublishError(BoxError::from(Withheld)))
    }

    fn counts_on_headers(&self) -> Option<&'static str> {
        PublishPipeline::counts_on_headers(self)
    }

    async fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> SinkOutcome<'p, PipelinePublishError>
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>,
    {
        // A `#[subscriber]` body is refused by its bounds, which name the layer and the publisher. A
        // hand-written body bounds this path alone, so its pairing is judged here, where the
        // published value is known to be a `Publisher`, when the binary is built.
        const {
            assert!(
                !<Self as PublishPipeline>::COUNTS_ON_HEADERS
                    || <<W::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS,
                "a publish layer needs headers, and a publisher this slot publishes to writes no \
                 headers. Name a publisher that writes headers there with `.out(..)`, or remove \
                 the `.publish_layer(..)`. Or move the layer to a router whose publishers all \
                 write headers: `Router::publish_layer`, mounted with `include_router`. A layer \
                 that writes no header needs none: implement `BarePublishLayer` for it instead of \
                 `PublishLayer`, and it runs over both"
            );
        }
        // The pipeline mutates the message, so the borrowed publish takes ownership of its parts
        // here; only a slot that actually has middleware pays for that.
        let (name, payload, headers) = msg.into_owned_parts();
        let mut out = <W::Payload as PayloadForm>::rebuilt(name.into(), payload, headers);
        // The middleware rewrites the message in place, so a refusal reports the message as the
        // stages left it, which is the one that was sent.
        self.run(&mut out, leaf, options).await.map_err(|error| {
            Refusal::of(error, &mut out, places).into_sink(out.name(), PipelinePublishError)
        })
    }
}

// The slot's own transforms, above whatever the app composed. They are the one stage that writes
// the broker's per-message settings, so this is where the call's options are copied: a transform
// completes what the call site set rather than replacing it.
impl<W, Stack, Pipeline> OutPipeline<W> for SlotTransforms<Stack, Pipeline>
where
    W: Publisher,
    Stack: PublishTransform<ForSlot, W::Options>,
    Pipeline: OutPipeline<W>,
{
    type Layers = Pipeline::Layers;
    type Error<E: StdError + Send + Sync + 'static> = Pipeline::Error<E>;

    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> Self::Error<E> {
        Pipeline::from_publish_error(err)
    }

    fn withheld<E: StdError + Send + Sync + 'static>() -> Option<Self::Error<E>> {
        Pipeline::withheld()
    }

    fn counts_on_headers(&self) -> Option<&'static str> {
        self.pipeline.counts_on_headers()
    }

    fn names_destination(&self) -> bool {
        <<Stack as PublishTransform<ForSlot, W::Options>>::Destination as NamesDestination>::NAMES
    }

    async fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> SinkOutcome<'p, Self::Error<P::Error>>
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>,
    {
        // The transforms mutate the message and the call's settings, so both are taken by value
        // here; only a slot that actually mounts one pays for that.
        let (name, payload, headers) = msg.into_owned_parts();
        let mut out = <W::Payload as PayloadForm>::rebuilt(name.into(), payload, headers);
        let mut resolved = options.cloned();
        self.stack
            .apply(&mut out, &mut resolved, &SlotContext::new(self.slot));
        // The rebuilt message is spent here, so what the transforms wrote moves on rather than
        // being copied on, and only what the transport needs alive travels with the send.
        let mut kept = <W::Payload as PayloadForm>::Spent::default();
        let sent = <W::Payload as PayloadForm>::handed_on(out, &mut kept);
        // What failed is the message the transforms wrote, and a buffer they wrote for this call
        // moves into the refusal, so the message outlives the call that built it.
        let refused = self
            .pipeline
            .send(leaf, sent, resolved.as_ref(), places)
            .await;
        refused.map_err(|refusal| refusal.reclaiming::<W::Payload>(&mut kept))
    }
}

/// The error of a publish that travelled a publish pipeline: a middleware rejected the message, or
/// the broker did.
///
/// The pipeline is generic over the publisher it ends in, so the broker's own error type does not
/// survive the chain; it travels as this error's [`source`](std::error::Error::source), the way a
/// reply's does.
#[derive(Debug, Error)]
#[error("failed to publish through the publish pipeline")]
pub struct PipelinePublishError(#[source] pub(super) BoxError);

impl PipelinePublishError {
    /// The error the middleware chain or the broker reported.
    #[must_use]
    pub fn into_source(self) -> BoxError {
        self.0
    }
}
