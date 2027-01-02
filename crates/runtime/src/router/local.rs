//! The router of a runner whose deliveries stay on the thread that polls them.
//!
//! [`Router::local`] starts a chain whose publish pipeline is a [`LocalPipeline`]. The marker is
//! what selects the local family's mounts: a definition included there mounts on a
//! [`Broker`], whose subscriber, messages and handler futures need not be `Send`. The chain
//! [`Router::new`] starts keeps the mounts of the multi-thread runner, which ask for `Send` and
//! name a source of the wrong broker in their errors.

use core::error::Error as StdError;
use core::marker::PhantomData;
use ruststream_core::{FromFramework, MaybeSend, MaybeSendSync, MaybeSync, Places};

use crate::batch::BatchDef;
use crate::handle::{AsBodyFn, AsDeclared, BodyTag};
use crate::input::{Materialize, Provided};
use crate::lifecycle::BoxError;
use crate::middleware::BlanketLayer;
use crate::middleware::Identity;
use crate::publish::MountPath;
use crate::publish::{
    LeftOut, OutPipeline, Outgoing, OverPipeline, PublishIdentity, PublishLayer, PublishPipeline,
    PublishStack, SendThrough, SinkOutcome,
};
use crate::publish_failure::{Refusal, Returned};
use crate::settings::{BatchSized, Declared, DefMountCodec, MountsWith, Sequential};
use crate::subscriber_def::SubscriberDef;
use crate::{
    BatchSubscriber, Broker, Connected, LocalSourceMessage, OutgoingFor, PayloadForm, Publisher,
    Serialized, SourceSubscriber, SubscriptionSource,
};

use super::builder::Router;
use super::mount::RouterMount;
use super::{IncludedRawBatchRouter, IncludedRouter, forms};

/// The publish pipeline of a [`Router::local`] chain: the `Pipe` its `Out` slots send through,
/// marked as the pipeline of a runner that polls every delivery on one thread.
///
/// The router reads the marker to pick the mounts of the local family, so a chain carries it
/// from its first step. A runner that hosts the whole app in one task (embassy's executor)
/// builds its scope's chain over it.
///
/// # Examples
///
/// ```
/// use ruststream::runtime::Router;
/// use ruststream_memory::local::LocalMemoryBroker;
/// use ruststream_runtime::LocalPipeline;
///
/// // The chain a device app's routes are written on.
/// let routes: Router<LocalMemoryBroker<4>, (), (), _, LocalPipeline> = Router::local();
/// # let _ = routes;
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalPipeline<Pipe = PublishIdentity>(pub(crate) Pipe);

impl<B: Broker + 'static> Router<B, (), (), Identity, LocalPipeline> {
    /// Creates an empty router for a broker of the local family, decoding with the
    /// [`DefaultCodec`](crate::codec::DefaultCodec).
    ///
    /// Its `include` mounts a definition on a broker whose subscriber, messages and handler
    /// futures need not be `Send`; a runner that hosts the app on one thread opens the finished
    /// chain against the connected broker.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::convert::Infallible;
    ///
    /// use ruststream::runtime::{Context, HandlerOutcome, Handle, Router, subscriber};
    /// use ruststream_memory::local::{LocalMemoryBroker, LocalMemorySource};
    /// use ruststream_runtime::{Deserialized, Input, SoloDeserialized};
    ///
    /// /// A reading as the device's sensor bus frames it, viewed in place.
    /// struct Reading<'a>(&'a [u8]);
    ///
    /// impl Deserialized for Reading<'_> {
    ///     type Output<'a> = Reading<'a>;
    ///     type Error = Infallible;
    ///
    ///     fn from_payload(payload: &[u8]) -> Result<Reading<'_>, Infallible> {
    ///         Ok(Reading(payload))
    ///     }
    /// }
    ///
    /// impl Input for Reading<'_> {
    ///     type Axis = SoloDeserialized<Reading<'static>>;
    /// }
    ///
    /// struct Log;
    ///
    /// impl Handle<Reading<'_>> for Log {
    ///     async fn handle(
    ///         &self,
    ///         reading: &Reading<'_>,
    ///         _outs: &(),
    ///         _ctx: &mut Context<'_>,
    ///     ) -> Result<(), HandlerOutcome> {
    ///         let _ = reading.0.len();
    ///         Ok(())
    ///     }
    /// }
    ///
    /// let routes = Router::<LocalMemoryBroker<4>, _, _, _, _>::local()
    ///     .include(subscriber(LocalMemorySource::new("readings"), Log).build());
    /// # let _ = routes;
    /// ```
    #[must_use]
    pub const fn local() -> Self {
        Self {
            routes: (),
            codec: (),
            layers: Identity,
            pipeline: LocalPipeline(PublishIdentity),
            _broker: PhantomData,
        }
    }
}

/// A definition's settings that fit the runner the chain's pipeline `Pipe` belongs to: every
/// setting on the multi-thread runner, and settings that name no worker count of their own on a
/// local chain, whose runner fixes its pools at its own mount site. Machinery; never named
/// directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` sets a worker count, which the embedded runner fixes at the mount site",
    note = "on EmbeddedApp write `.include(def).pool::<N>()` or `.keyed::<N>()`; `threads(n)` runs \
            only on the tokio runtime"
)]
pub trait PoolFits<Pipe> {}

impl<Settings, Pipe: PublishPipeline> PoolFits<Pipe> for Settings {}

impl<Settings: Sequential, Pipe> PoolFits<LocalPipeline<Pipe>> for Settings {}

/// Whether a definition's body runs where the chain mounts it: a body function on a multi-thread
/// chain returns a `Send` future; a local chain asks nothing of it; a definition that is its own
/// body (`subscriber(..)`, a `Handle` impl) carries its own bound. Machinery; never named
/// directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this handler cannot run on the multi-thread runner: its future is not `MaybeSend`",
    note = "the multi-thread runner moves a handler between threads at each `.await`; keep only \
            `MaybeSend` values across an `.await` in the handler (an `Arc` where it holds an `Rc`), \
            or mount it on an `EmbeddedApp`, which polls it on one thread"
)]
pub trait BodyFits<Pipe, Mk> {
    /// What a scope's chain reads the mount's output through: when the body does not fit, the
    /// output has no type and the compiler reports the failure once, at the `include`.
    type Fits;
}

// Bounded by `Declared` so a body function matches the other impl alone, and the marker is inferred
// from the body even where the chain reads its output through `Fits`.
impl<D: Declared, Pipe> BodyFits<Pipe, AsDeclared> for D {
    type Fits = ();
}

impl<F, M, I, O, X, Fut, Pipe> BodyFits<Pipe, AsBodyFn<M, I, O, X>> for F
where
    Pipe: PublishPipeline,
    F: Fn(BodyTag<M>, I, O, X) -> Fut,
    Fut: Future + MaybeSend,
{
    type Fits = ();
}

impl<F, M, I, O, X, Pipe> BodyFits<LocalPipeline<Pipe>, AsBodyFn<M, I, O, X>> for F {
    type Fits = ();
}

/// The publish pipeline a router's chain carries, read off the router type. Machinery; never
/// named directly.
#[doc(hidden)]
pub trait RouterPipe {
    /// The chain's pipeline: a [`LocalPipeline`] on a local chain.
    type Pipe;
}

impl<B, Routes, RouteCodec, RouteLayers, Pipe> RouterPipe
    for Router<B, Routes, RouteCodec, RouteLayers, Pipe>
{
    type Pipe = Pipe;
}

/// A chain whose registrations take a worker count at run time: the multi-thread runner's.
/// Machinery; never named directly.
///
/// # Examples
///
/// [`Router::workers`] does not exist on a local chain:
///
/// ```compile_fail
/// # use std::convert::Infallible;
/// # use std::future::ready;
/// use ruststream::nonzero;
/// use ruststream::runtime::{Context, HandlerOutcome, Handle, Router, Workers, subscriber};
/// use ruststream_memory::local::{LocalMemoryBroker, LocalMemorySource};
/// use ruststream_runtime::{Deserialized, Input, SoloDeserialized};
/// # struct Reading<'a>(&'a [u8]);
/// # impl Deserialized for Reading<'_> {
/// #     type Output<'a> = Reading<'a>;
/// #     type Error = Infallible;
/// #     fn from_payload(payload: &[u8]) -> Result<Reading<'_>, Infallible> { Ok(Reading(payload)) }
/// # }
/// # impl Input for Reading<'_> { type Axis = SoloDeserialized<Reading<'static>>; }
/// # struct Log;
/// # impl Handle<Reading<'_>> for Log {
/// #     fn handle(&self, r: &Reading<'_>, _: &(), _: &mut Context<'_>)
/// #         -> impl Future<Output = Result<(), HandlerOutcome>> { let _ = r.0; ready(Ok(())) }
/// # }
/// let routes = Router::<LocalMemoryBroker<4>, _, _, _, _>::local()
///     .include(subscriber(LocalMemorySource::new("readings"), Log).build())
///     .workers(Workers::pool(nonzero!(4)));
/// ```
///
/// Neither does the attribute's `workers(..)` clause:
///
/// ```compile_fail
/// use ruststream::runtime::{HandlerOutcome, Router, SubscriberSettings};
/// use ruststream::{Deserialized, subscriber};
/// use ruststream_memory::local::{LocalMemoryBroker, LocalMemorySource};
///
/// #[derive(Deserialized)]
/// struct Reading<'a>(&'a [u8]);
///
/// #[subscriber(LocalMemorySource, workers(4))]
/// async fn log(reading: &Reading<'_>) -> HandlerOutcome {
///     let _ = reading.0.len();
///     HandlerOutcome::ack()
/// }
///
/// let routes = Router::<LocalMemoryBroker<4>, _, _, _, _>::local().include(log.name("readings"));
/// ```
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "a registration on a local router takes no worker count at run time",
    note = "the embedded runner fixes the count at its mount site: on EmbeddedApp write \
            `.include(def).pool::<N>()` or `.keyed::<N>()`"
)]
pub trait TakesWorkers {}

// The help that would list the pipelines this holds for names the multi-thread runner's machinery,
// which a local chain's author has no use for.
#[diagnostic::do_not_recommend]
impl<Pipe: PublishPipeline> TakesWorkers for Pipe {}

/// A router-scope layer that fits the chain's runner: any layer on the multi-thread runner's
/// chain, and a [`BlanketLayer`] on a local chain. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` runs on the tokio runtime",
    label = "this layer does not wrap a local router's handlers",
    note = "a layer on a router started with `Router::local()` implements `BlanketLayer`"
)]
pub trait LayerFits<Pipe> {}

#[diagnostic::do_not_recommend]
impl<Layer, Pipe: PublishPipeline> LayerFits<Pipe> for Layer {}

#[diagnostic::do_not_recommend]
impl<Layer: BlanketLayer, Pipe> LayerFits<LocalPipeline<Pipe>> for Layer {}

impl<Pipe: PublishPipeline> MountPath for LocalPipeline<Pipe> {
    fn take_own_told(&mut self) {
        self.0.separate_told();
    }
}

// A local chain's replies travel the pipeline it was built with, over the one it is mounted
// under, the way any router's do.
impl<Pipe: OverPipeline> OverPipeline for LocalPipeline<Pipe> {
    type Over<Tail: PublishPipeline + Clone + MaybeSend + 'static> = Pipe::Over<Tail>;

    fn over<Tail: PublishPipeline + Clone + MaybeSend + 'static>(
        &self,
        tail: &Tail,
    ) -> Self::Over<Tail> {
        self.0.over(tail)
    }
}

// A local chain's replies and slot publishes go straight to the broker: the publish layers of
// the multi-thread runner's app do not reach it.
impl<P: Publisher> SendThrough<P> for LocalPipeline<PublishIdentity> {
    fn tell_left_out<Q: Publisher>(&self, _send: &Q, _left: LeftOut<'_>) {}

    // The publisher's own future, which is `Send` exactly where the publisher's is.
    #[allow(clippy::future_not_send)]
    async fn send_through<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> Result<(), BoxError> {
        // The broker is the last reader of this message, as in `PublishIdentity`.
        let msg = <P::Payload as PayloadForm>::leaving(&mut *out);
        let outcome = send.send(msg, options, FromFramework::__VALUE).await;
        // A refusal puts the message back into `out`, so the caller reads what was sent.
        outcome
            .map_err(Returned::of::<P::Payload>)
            .map_err(|returned| returned.restore::<P::Payload>(out))
    }

    fn send_ready<'a, 'p: 'a, Reply: Serialized + MaybeSync>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        reply: &'a Reply,
        encode: <P::Payload as PayloadForm>::Encode<'a>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a {
        PublishPipeline::send_ready(&PublishIdentity, send, destination, reply, encode, places)
    }
}

// The bottom of a local slot's publish path: the leaf call, lent the message as it arrives, with
// nothing rebuilt or copied and the leaf's own error.
impl<W> OutPipeline<W> for LocalPipeline<PublishIdentity> {
    type Error<E: StdError + Send + Sync + 'static> = E;

    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> E {
        err
    }

    fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> impl Future<Output = SinkOutcome<'p, P::Error>> + MaybeSend
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>,
    {
        // The identity pipeline's own send: under the harness it records the publish with the
        // destination it went to, and it does so when the future is polled, inside the slot's
        // publishing scope.
        <PublishIdentity as OutPipeline<W>>::send(&PublishIdentity, leaf, msg, options, places)
    }
}

// The same two steps under layers: the router's chain sends, with the futures it has.
impl<P: Publisher, H: PublishLayer, T: PublishPipeline> SendThrough<P>
    for LocalPipeline<PublishStack<H, T>>
{
    fn tell_left_out<Q: Publisher>(&self, send: &Q, left: LeftOut<'_>) {
        SendThrough::<P>::tell_left_out(&self.0, send, left);
    }

    fn send_through<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a {
        self.0.send_through(out, send, options)
    }

    fn send_ready<'a, 'p: 'a, Reply: Serialized + MaybeSync>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        reply: &'a Reply,
        encode: <P::Payload as PayloadForm>::Encode<'a>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a {
        SendThrough::send_ready(&self.0, send, destination, reply, encode, places)
    }
}

impl<W, H, T> OutPipeline<W> for LocalPipeline<PublishStack<H, T>>
where
    PublishStack<H, T>: OutPipeline<W>,
{
    type Error<E: StdError + Send + Sync + 'static> =
        <PublishStack<H, T> as OutPipeline<W>>::Error<E>;

    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> Self::Error<E> {
        <PublishStack<H, T> as OutPipeline<W>>::from_publish_error(err)
    }

    fn withheld<E: StdError + Send + Sync + 'static>() -> Option<Self::Error<E>> {
        <PublishStack<H, T> as OutPipeline<W>>::withheld()
    }

    fn warn_slot_left_out<P: Publisher>(&self, leaf: &P, left: LeftOut<'_>) {
        <PublishStack<H, T> as OutPipeline<W>>::warn_slot_left_out(&self.0, leaf, left);
    }

    fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> impl Future<Output = SinkOutcome<'p, Self::Error<P::Error>>> + MaybeSend
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>,
    {
        <PublishStack<H, T> as OutPipeline<W>>::send(&self.0, leaf, msg, options, places)
    }
}

/// How a router's publish chain takes one more layer, in front of the ones it has: a local chain
/// keeps its marker around the result. Machinery.
#[doc(hidden)]
pub trait TakesPublishLayer<N> {
    /// The chain with the layer added.
    type Out;

    /// Adds `layer` to run ahead of the chain's own.
    fn with_layer(self, layer: N) -> Self::Out;
}

impl<N> TakesPublishLayer<N> for PublishIdentity {
    type Out = PublishStack<N, Self>;

    fn with_layer(self, layer: N) -> Self::Out {
        PublishStack::new(layer, self)
    }
}

impl<N, H, T> TakesPublishLayer<N> for PublishStack<H, T> {
    type Out = PublishStack<N, Self>;

    fn with_layer(self, layer: N) -> Self::Out {
        PublishStack::new(layer, self)
    }
}

impl<N, Pipe> TakesPublishLayer<N> for LocalPipeline<Pipe> {
    type Out = LocalPipeline<PublishStack<N, Pipe>>;

    fn with_layer(self, layer: N) -> Self::Out {
        LocalPipeline(PublishStack::new(layer, self.0))
    }
}

/// What a definition's single-delivery input decodes with when it mounts on a local router of
/// broker `B` with the surface codec `RouteCodec`.
type SoloDecoder<Def, B, RouteCodec> =
    DefMountCodec<Def, <Def as SubscriberDef>::Input, RouteCodec, Connected<B>>;

impl<B, Routes, RouteCodec, RouteLayers, Pipe, Def>
    RouterMount<Router<B, Routes, RouteCodec, RouteLayers, LocalPipeline<Pipe>>, Def>
    for forms::Subscribing
where
    B: Broker + 'static,
    Def: SubscriberDef + MountsWith<<Def as SubscriberDef>::Input, RouteCodec, Connected<B>>,
    Def::Source: SubscriptionSource<Connected<B>> + 'static,
    Def::Input: Materialize<SoloDecoder<Def, B, RouteCodec>, LocalSourceMessage<B, Def::Source>>,
    Def::Handler: 'static,
{
    type Out = IncludedRouter<
        B,
        Def::Source,
        Def,
        SoloDecoder<Def, B, RouteCodec>,
        RouteCodec,
        RouteLayers,
        LocalPipeline<Pipe>,
        Routes,
    >;

    fn begin(
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, LocalPipeline<Pipe>>,
    ) -> Self::Out {
        let codec = def.mounted_codec(&router.codec);
        let source = def.source();
        router.mount_subscriber(source, def, codec)
    }
}

// The self-deserializing input kind decodes with `()`, so the chain's codec parameter is left
// unconstrained and the mount works without any codec feature enabled.
impl<B, Routes, RouteCodec, RouteLayers, Pipe, Def, F>
    RouterMount<Router<B, Routes, RouteCodec, RouteLayers, LocalPipeline<Pipe>>, Def>
    for forms::RawSubscribing
where
    B: Broker + 'static,
    Def: SubscriberDef<Input = Provided<F>>,
    Def::Source: SubscriptionSource<Connected<B>> + 'static,
    Def::Handler: 'static,
    F: MaybeSendSync + 'static,
{
    type Out = IncludedRouter<
        B,
        Def::Source,
        Def,
        (),
        RouteCodec,
        RouteLayers,
        LocalPipeline<Pipe>,
        Routes,
    >;

    fn begin(
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, LocalPipeline<Pipe>>,
    ) -> Self::Out {
        let source = def.source();
        router.mount_subscriber(source, def, ())
    }
}

// A self-deserializing batch decodes nothing, so the chain's codec parameter stays
// unconstrained here too.
impl<B, Routes, RouteCodec, RouteLayers, Pipe, Def, F>
    RouterMount<Router<B, Routes, RouteCodec, RouteLayers, LocalPipeline<Pipe>>, Def>
    for forms::RawBatch
where
    B: Broker + 'static,
    Def: BatchDef<Input = Provided<F>> + BatchSized,
    Def::Source: SubscriptionSource<Connected<B>> + 'static,
    SourceSubscriber<B, Def::Source>: BatchSubscriber,
    Def::Handler: 'static,
    F: MaybeSendSync + 'static,
{
    type Out = IncludedRawBatchRouter<
        B,
        Def::Source,
        Def,
        F,
        RouteCodec,
        RouteLayers,
        LocalPipeline<Pipe>,
        Routes,
    >;

    fn begin(
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, LocalPipeline<Pipe>>,
    ) -> Self::Out {
        let source = def.source();
        router.mount_raw_batch(source, def)
    }
}
