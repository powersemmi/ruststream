//! The [`Router`] builder: chaining registrations, codecs and layers, and mounting the result.

use crate::Meta;
#[cfg(ruststream_alloc)]
use alloc::borrow::ToOwned;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use ruststream_core::NameText;
use ruststream_core::{MaybeSend, MaybeSendSync, MaybeSync};

use core::num::NonZeroU32;

use crate::{Broker, Connected, CopyPath, PublishPolicy, Publisher, RetryDeclaration, Subscriber};

#[cfg(ruststream_alloc)]
use crate::BrokerMoves;
use crate::dispatch::Workers;
use crate::failure::FailurePolicies;
use crate::handler::Handler;
#[cfg(ruststream_alloc)]
use crate::metadata::{HandlerMetadata, OutgoingKind, PublishDescription};
use crate::middleware::{BlanketLayer, Identity, Layer, Stack};
#[cfg(ruststream_alloc)]
use crate::publish::OverPipeline;
use crate::publish::{
    FitsOffer, ForReply, NamesDestination, NarrowToUse, PublishIdentity, PublishLayer,
    PublishPipeline, PublishTransform, Reads,
};
#[cfg(ruststream_alloc)]
use crate::redelivery::RetrySetup;
use crate::redelivery::{PublishesCopiesHere, RetryParts};
use crate::retry::{
    Absent, DeclareCap, DeclareDeadLetter, DeclareMount, Present, Retry, RetryOffer, RetryOpen,
    RetryStackUse, RouteDeclaring, RoutePosition, SettlesDestination,
};
use crate::slot::{NoReply, OutAttachment, SlotCodec};

use super::MergedRouter;
use super::builders::RouterWith;
use super::local::{LayerFits, TakesPublishLayer, TakesWorkers};
#[cfg(ruststream_alloc)]
use super::mount_sink::MountSink;
use super::routes::{
    AttemptsCounted, BatchRoute, DeclaredRoute, HandleRoute, PublishesUnder, RetriedRoute,
    RetryDestinationsDeclared, RouteMetadata, RouteSubscription, SubscribeRoute,
};
#[cfg(ruststream_alloc)]
use super::routes::{MountRoute, RouterDef};
#[cfg(ruststream_alloc)]
use super::routes::{RouteMeta, RouterHandlers};

mod mount;

/// A statically-typed, lazily-bound group of handler registrations, not attached to any broker.
///
/// Build it by chaining (each call consumes the router and returns a new type that carries the
/// added registration), then mount it with
/// [`include_router`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html#method.include_router). The registration list `Routes` is
/// an opaque nested tuple, so a builder function returns `impl RouterDef<B>` instead of naming the
/// type.
///
/// The codec parameter `C` is the codec the `include` family decodes with. It starts as `()`,
/// meaning the [`DefaultCodec`](crate::codec::DefaultCodec); switch it for the rest of the chain
/// with [`with_codec`](Self::with_codec).
///
/// The layer parameter `Layers` is the router's own middleware stack, grown with
/// [`layer`](Self::layer). It wraps every handler in the router when the router is mounted, inside
/// the app's global stack.
///
/// What the router publishes is wrapped by its own publish layers, added with
/// [`publish_layer`](Self::publish_layer).
///
/// # Examples
///
/// ```no_run
/// # #[cfg(feature = "json")]
/// # fn build() {
/// use ruststream::memory::MemoryBroker;
/// use ruststream::runtime::{Context, Handle, HandlerOutcome, Router, RouterDef, subscriber};
///
/// #[derive(serde::Deserialize, schemars::JsonSchema)]
/// struct Event {
///     id: u64,
/// }
///
/// struct Audit;
///
/// impl Handle<Event> for Audit {
///     async fn handle(
///         &self,
///         event: &Event,
///         _outs: &(),
///         _ctx: &mut Context<'_>,
///     ) -> Result<(), HandlerOutcome> {
///         let _ = event.id;
///         Ok(())
///     }
/// }
///
/// fn routes() -> impl RouterDef<MemoryBroker> {
///     Router::<MemoryBroker>::new().include(subscriber("events", Audit).build())
/// }
/// // later: app.with_broker(broker, |b| b.include_router(routes()));
/// # }
/// ```
pub struct Router<B, Routes = (), C = (), Layers = Identity, Pipe = PublishIdentity> {
    pub(super) routes: Routes,
    pub(super) codec: C,
    pub(super) layers: Layers,
    /// The publish layers of this chain. Its [`Out`](crate::Out) slots send through them alone,
    /// under each slot's own `.transform(..)` steps. Its replies, retry copies and dead letters
    /// run them ahead of the layers the router is mounted under.
    ///
    /// A slot's pipeline is part of the instantiated definition's type, so it is fixed when the
    /// slot binds - which is at `include`, before an app exists. A router built on its own
    /// therefore carries its own layers alone here ([`PublishIdentity`] when it has none); the
    /// chain a [`BrokerScope`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html) drives carries the app's own
    /// pipeline, because there the app is already known.
    pub(super) pipeline: Pipe,
    pub(super) _broker: PhantomData<fn() -> B>,
}

impl<B: Broker + 'static> Default for Router<B> {
    fn default() -> Self {
        Self {
            routes: (),
            codec: (),
            layers: Identity,
            pipeline: PublishIdentity,
            _broker: PhantomData,
        }
    }
}

impl<B, Routes, C, Layers, Pipe> fmt::Debug for Router<B, Routes, C, Layers, Pipe> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Router").finish_non_exhaustive()
    }
}

impl<B: Broker + 'static> Router<B, ()> {
    /// Creates an empty router decoding with the [`DefaultCodec`](crate::codec::DefaultCodec).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl<B: Broker + 'static, RouteCodec, RouteLayers, RoutePipe>
    Router<B, (), RouteCodec, RouteLayers, RoutePipe>
{
    /// Adds a router-scope middleware layer, wrapping every handler in this router when the
    /// router is mounted. The first layer added runs outermost within the router; the app's
    /// global [`layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.layer) stack wraps outside it.
    ///
    /// The layer must be a [`BlanketLayer`] (it applies to handlers whose concrete types the
    /// router hides), like the app-global stack, and it is declared before the router's first
    /// registration: after one, `.layer(..)` rides that registration instead
    /// ([`Router::layer`](Router::layer) on a registration), exactly as the other steps of the
    /// chain ride the position named before them.
    #[must_use]
    pub fn layer<N>(self, layer: N) -> Router<B, (), RouteCodec, Stack<N, RouteLayers>, RoutePipe>
    where
        N: LayerFits<RoutePipe>,
    {
        Router {
            routes: self.routes,
            codec: self.codec,
            layers: Stack::new(layer, self.layers),
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }

    /// Adds a publish layer around what this router publishes: its replies, batch replies,
    /// [`Out`](crate::Out) slots, retry copies and dead letters.
    ///
    /// The layer added last runs first, as with the app's
    /// [`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer).
    /// It is declared before the router's first registration.
    ///
    /// On a reply, a retry copy and a dead letter, this router's layers run first, then those of
    /// the router it is merged into, then the app's, then the send. An `Out` slot runs the layers
    /// of its own router alone: it is closed at `include`, before the router is merged or mounted.
    ///
    /// So the app's layers stay off the `Out` slots of a router mounted with `include_router`,
    /// and a layer those publishes need goes on the router. The same layer on the app and on a
    /// router runs twice on that router's replies, retry copies and dead letters, and once on
    /// its slots. To run a publish layer once on every publish:
    ///
    /// - where no router has an `Out` slot, add it to the app alone;
    /// - otherwise add it to every router, mount each with its own `include_router` and every
    ///   handler through a router, and leave it off the app.
    ///
    /// A [`PublishLayer`] follows this rule where every publisher under it writes headers.
    /// Otherwise add it to the routers whose publishers all do, and leave it off the app.
    ///
    /// A router merged into one that has the layer runs it twice on its replies and copies.
    ///
    /// A router with publish layers has another type, so its function returns
    /// `impl RouterDef<B>` rather than `Router<B, impl RouterDef<B>>`, and `include_router`
    /// mounts it.
    ///
    /// A [`PublishLayer`] needs headers and does not compile over a publisher without them; over a
    /// router merged into this one, startup refuses it instead. A layer that writes none
    /// implements [`BarePublishLayer`](crate::BarePublishLayer) and runs over both.
    ///
    /// A `Serialized` reply runs the publish layers as an encoded one does, with no codec and no
    /// reply transform. Over a destination without headers it leaves without a layer that needs
    /// them, and the app warns of it at startup. The publishes of a transaction a handler opens
    /// run no publish layer.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use std::error::Error;
    ///
    /// use ruststream::memory::prelude::*;
    /// use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
    /// use serde::{Deserialize, Serialize};
    ///
    /// /// Marks what leaves the orders module and carries no mark yet.
    /// #[derive(Clone)]
    /// struct FromOrders;
    ///
    /// impl PublishLayer for FromOrders {
    ///     async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
    ///         &'a self,
    ///         out: &'a mut Outgoing<'_>,
    ///         next: PublishNext<'a, N, P>,
    ///     ) -> Result<(), Box<dyn Error + Send + Sync>> {
    ///         if !out.headers().contains("x-module") {
    ///             out.headers_mut().insert("x-module", "orders");
    ///         }
    ///         next.run(out).await
    ///     }
    /// }
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Receipt {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders", reply("receipts"))]
    /// async fn confirm(order: &Order) -> Receipt {
    ///     Receipt { id: order.id }
    /// }
    ///
    /// fn orders() -> impl RouterDef<MemoryBroker> {
    ///     Router::new()
    ///         .publish_layer(FromOrders)
    ///         .include(confirm)
    ///         .build()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0"))
    ///         .with_broker(MemoryBroker::new(), |b| b.include_router(orders()))
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[must_use]
    pub fn publish_layer<N>(
        self,
        layer: N,
    ) -> Router<B, (), RouteCodec, RouteLayers, RoutePipe::Out>
    where
        N: PublishLayer + Clone + 'static,
        RoutePipe: TakesPublishLayer<N>,
    {
        Router {
            routes: self.routes,
            codec: self.codec,
            layers: self.layers,
            pipeline: self.pipeline.with_layer(layer),
            _broker: PhantomData,
        }
    }
}

impl<B: Broker + 'static, RouteCodec, RoutePipe> Router<B, (), RouteCodec, Identity, RoutePipe> {
    /// The empty chain a [`BrokerScope`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html) drives one registration
    /// through: the scope's codec and its publish pipeline, with no router-scope layers of its
    /// own (the app's stack wraps at the drain, as it does for any router).
    #[doc(hidden)]
    pub const fn for_scope(codec: RouteCodec, pipeline: RoutePipe) -> Self {
        Self {
            routes: (),
            codec,
            layers: Identity,
            pipeline,
            _broker: PhantomData,
        }
    }
}

impl<B: Broker + 'static, Routes, RouteCodec, RouteLayers, RoutePipe>
    Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>
{
    /// Sets the codec that subsequent `include` calls decode with, replacing the default.
    ///
    /// Registrations already in the chain keep the codec they were mounted with, so the codec can
    /// change mid-chain.
    #[must_use]
    pub fn with_codec<C>(self, codec: C) -> Router<B, Routes, C, RouteLayers, RoutePipe> {
        Router {
            routes: self.routes,
            codec,
            layers: self.layers,
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }

    /// Appends every registration of `other` after this router's own, keeping each router's codec
    /// and layer stack.
    ///
    /// The merged router's handlers stay wrapped by its own layers; this router's layers wrap
    /// around them as well once mounted (scopes nest).
    ///
    /// Publish layers nest the same way on the merged router's replies, retry copies and dead
    /// letters: its own run first, then this router's. Its [`Out`](crate::Out) slots run its own
    /// alone.
    ///
    /// # Examples
    ///
    /// Two modules' routers mounted as one group:
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// use serde::Deserialize;
    ///
    /// # #[derive(Deserialize)]
    /// # struct Order {
    /// #     id: u64,
    /// # }
    /// # #[derive(Deserialize)]
    /// # struct Shipment {
    /// #     order_id: u64,
    /// # }
    /// #[subscriber("orders")]
    /// async fn accept(order: &Order) -> HandlerOutcome {
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[subscriber("shipments")]
    /// async fn dispatch(shipment: &Shipment) -> HandlerOutcome {
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn orders() -> Router<MemoryBroker, impl RouterDef<MemoryBroker>> {
    ///     Router::new().include(accept)
    /// }
    ///
    /// fn shipping() -> Router<MemoryBroker, impl RouterDef<MemoryBroker>> {
    ///     Router::new().include(dispatch)
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("routing", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include_router(orders().merge(shipping()))
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[must_use]
    pub fn merge<R2, C2, L2, P2>(
        self,
        other: Router<B, R2, C2, L2, P2>,
    ) -> MergedRouter<B, R2, C2, L2, P2, RouteCodec, RouteLayers, RoutePipe, Routes>
    where
        L2: BlanketLayer,
    {
        self.with_route(other)
    }

    /// Attaches `handler` to an already-created `subscriber`. Machinery, not the user path: a
    /// service mounts definitions with [`include`](Router::include) and the value constructors
    /// ([`subscriber`](crate::subscriber), ...).
    ///
    /// The subscriber is created up front (before connect), the handler arrives fully wired (a
    /// decode adapter included, see [`typed`](crate::typed)), and the metadata is the
    /// caller's to assemble. That is the shape the runtime's own dispatch tests and a broker
    /// author holding a hand-built subscriber need, and nothing above it.
    #[allow(clippy::type_complexity)] // the grown chain's own type; an alias would hide the route
    pub fn handle<S, H>(
        self,
        subscriber: S,
        handler: H,
        meta: Meta,
    ) -> Router<B, (HandleRoute<S, H>, Routes), RouteCodec, RouteLayers, RoutePipe>
    where
        S: Subscriber + MaybeSend + 'static,
        H: Handler<S::Message> + 'static,
    {
        self.with_route(HandleRoute {
            subscriber,
            handler,
            meta,
            policies: FailurePolicies::default(),
        })
    }

    /// Prepends one registration to the chain, carrying the codec, layers and pipeline over: the
    /// shared tail of every step that adds a route.
    fn with_route<Route>(
        self,
        route: Route,
    ) -> Router<B, (Route, Routes), RouteCodec, RouteLayers, RoutePipe> {
        Router {
            routes: (route, self.routes),
            codec: self.codec,
            layers: self.layers,
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }
}

impl<B, S, H, Cx, Routes, RouteCodec, RouteLayers, RoutePipe>
    Router<B, (SubscribeRoute<S, H, Cx>, Routes), RouteCodec, RouteLayers, RoutePipe>
{
    /// Sets the concurrency policy of the registration just added (the preceding `include`
    /// call), replacing its default.
    ///
    /// The functional-path counterpart of the macro's `workers(..)` clause: [`Workers::pool`]
    /// processes up to `n` deliveries of this subscriber concurrently, [`Workers::keyed`]
    /// dispatches over per-key sequential workers. On an `include`d definition this overrides the
    /// attribute's `workers(..)` clause and the chained
    /// [`workers`](crate::SubscriberSettings::workers) setting alike.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Job {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("jobs")]
    /// async fn work(job: &Job) -> HandlerOutcome {
    ///     tracing::info!(job.id, "done");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn jobs() -> Router<MemoryBroker, impl RouterDef<MemoryBroker>> {
    ///     // Four workers; the jobs of one key stay in order on one worker.
    ///     Router::new()
    ///         .include(work)
    ///         .workers(Workers::keyed(nonzero!(4)))
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include_router(jobs())
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[must_use]
    pub fn workers(mut self, workers: Workers) -> Self
    where
        // A local chain's runner fixes its pools at its own mount site.
        RoutePipe: TakesWorkers,
    {
        self.routes.0.workers = workers;
        self
    }

    /// Wraps the registration just added (the preceding `include` call) with `layer`, outside its
    /// decode step, so the layer sees the raw delivery.
    ///
    /// The per-registration counterpart of the app-wide
    /// [`RustStream::layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.layer) and the router-wide
    /// [`layer`](Router::layer) on a fresh router: those two wrap every handler in their scope, so
    /// they take a [`BlanketLayer`], which cannot be written for a layer fixed to one message
    /// type. This one wraps exactly one registration, whose handler type is still concrete here,
    /// so it takes an ordinary [`Layer`] - which is what a [`DynStack`](crate::DynStack)
    /// over the broker's own message type is.
    ///
    /// Which of the two a `.layer(..)` call is follows what the chain named before it, like every
    /// other step: on a router with no registrations yet it is the router's own, and after an
    /// `include` it is that registration's. It repeats: each call wraps what the calls before it
    /// produced, the last one outermost.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// use ruststream::runtime::layers::TracingLayer;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Job {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("jobs")]
    /// async fn work(job: &Job) -> HandlerOutcome {
    ///     tracing::info!(job.id, "done");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn jobs() -> Router<MemoryBroker, impl RouterDef<MemoryBroker>> {
    ///     // Every handler of this router runs inside the tracing layer's span.
    ///     Router::new().include(work).layer(TracingLayer::default())
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include_router(jobs())
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[must_use]
    // The call site reads `.layer(TracingLayer::default())`, so the layer travels by value like
    // every other builder argument; `Layer::layer` only borrows it.
    #[allow(clippy::needless_pass_by_value, clippy::type_complexity)]
    pub fn layer<N>(
        self,
        layer: N,
    ) -> Router<B, (SubscribeRoute<S, N::Handler, Cx>, Routes), RouteCodec, RouteLayers, RoutePipe>
    where
        N: Layer<H>,
    {
        let SubscribeRoute {
            source,
            handler,
            meta,
            policies,
            workers,
            _context: context,
        } = self.routes.0;
        Router {
            routes: (
                SubscribeRoute {
                    source,
                    handler: layer.layer(handler),
                    meta,
                    policies,
                    workers,
                    _context: context,
                },
                self.routes.1,
            ),
            codec: self.codec,
            layers: self.layers,
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }
}

impl<B, S, H, Cx, Size, Routes, RouteCodec, RouteLayers, RoutePipe>
    Router<B, (BatchRoute<S, H, Cx, Size>, Routes), RouteCodec, RouteLayers, RoutePipe>
{
    /// Sets the concurrency policy of the batch registration just added (the preceding batch
    /// `include` call), replacing its default.
    ///
    /// [`Workers::pool`] keeps up to `n` batches in flight at once. Keyed workers order single
    /// messages per key and do not apply to batches: a [`Workers::keyed`] policy here behaves
    /// like a plain pool of the same size.
    #[must_use]
    pub fn workers(mut self, workers: Workers) -> Self
    where
        // A local chain's runner fixes its pools at its own mount site.
        RoutePipe: TakesWorkers,
    {
        self.routes.0.workers = workers;
        self
    }
}

impl<B, Head, Tail, RouteCodec, RouteLayers, RoutePipe>
    Router<B, (Head, Tail), RouteCodec, RouteLayers, RoutePipe>
{
    /// Names the publish policy of one position of the registration just added (the preceding
    /// `include` call).
    ///
    /// A form that publishes nothing of its own is a finished route by the time `include`
    /// returns, and the one position such a registration still has is the deferred retry - see
    /// [`Retry`](crate::Retry). Naming it opens a mount chain over that route, so the
    /// steps after it are the slot steps and `.build()` hands the router back.
    ///
    /// Name it after that registration's other settings ([`workers`](Self::workers),
    /// [`layer`](Self::layer)): those read the route this call wraps.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream::memory::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Job {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("jobs")]
    /// async fn work(job: &Job) -> HandlerOutcome {
    ///     tracing::info!(job.id, "done");
    ///     HandlerOutcome::retry_after(Duration::from_secs(30))
    /// }
    ///
    /// fn jobs() -> Router<MemoryBroker, impl RouterDef<MemoryBroker>> {
    ///     // The copies a `retry_after` publishes leave through this policy.
    ///     Router::new().include(work).out(Retry, Publish).build()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include_router(jobs())
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    // The unit marker drives inference, so it travels by value to keep the call site
    // `.out(Retry, ..)`, like every other position's.
    #[allow(clippy::needless_pass_by_value)]
    pub fn out<M, Policy>(
        self,
        marker: M,
        policy: Policy,
    ) -> <M as RoutePosition<B, Self, Policy>>::Out
    where
        M: RoutePosition<B, Self, Policy>,
    {
        let _ = marker;
        M::bind(self, policy)
    }

    /// The same call with the marker spelled out: `.out(Retry, policy)`.
    ///
    /// It opens the same mount chain, so the slot steps follow it and `.build()` finishes it.
    pub fn out_retry<Policy>(self, policy: Policy) -> <Retry as RoutePosition<B, Self, Policy>>::Out
    where
        Retry: RoutePosition<B, Self, Policy>,
    {
        self.out(Retry, policy)
    }
}

// A declaration names no publisher, so it is made the same way on a router of either family.
impl<B, Head, Tail, RouteCodec, RouteLayers, RoutePipe>
    Router<B, (Head, Tail), RouteCodec, RouteLayers, RoutePipe>
{
    /// Caps the deliveries one message of the registration just added gets, counting the first.
    ///
    /// See [`RouterWith::max_attempts`]: the declaration is the same on every form, and this is
    /// the call for a registration that was a finished route the moment `include` returned. It
    /// opens a mount chain, so `.dead_letter(..)`, `.out_retry(..)` and `.build()` follow it.
    ///
    /// A registration whose types rule out any count of its attempts does not compile. One where
    /// only a value rules it out is refused at startup.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn max_attempts(
        self,
        attempts: NonZeroU32,
    ) -> RouterWith<DeclareMount, Self, (), RouteDeclaring<Present, Absent>>
    where
        Head: RetryOpen,
    {
        RouterWith::new((), (NoReply, ()).declare_cap(attempts), self)
    }

    /// Names where a delivery of the registration just added goes once its attempts run out.
    ///
    /// See [`RouterWith::dead_letter`].
    ///
    /// A registration whose types rule out any count of its attempts does not compile. One where
    /// only a value rules it out is refused at startup.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn dead_letter(
        self,
        destination: impl Into<NameText>,
    ) -> RouterWith<DeclareMount, Self, (), RouteDeclaring<Absent, Present>>
    where
        Head: RetryOpen,
    {
        RouterWith::new(
            (),
            (NoReply, ()).declare_dead_letter(destination.into()),
            self,
        )
    }
}

#[cfg(ruststream_alloc)]
impl<B: Broker + 'static, Routes: RouterHandlers, C, Layers, Pipe>
    Router<B, Routes, C, Layers, Pipe>
{
    /// Returns metadata for every registered handler, in registration order.
    #[must_use]
    pub fn handlers(&self) -> Vec<HandlerMetadata> {
        let mut out = Vec::new();
        self.routes.collect_handlers(&mut out);
        out
    }
}

/// The broker a router's registrations mount on, read off the router type.
///
/// A mount chain names its router, not its broker, so this is how `.out(Retry, policy)` reaches
/// the broker the policy pairs against. Machinery; never named directly.
#[doc(hidden)]
pub trait RouterBroker {
    /// The broker every registration of this router mounts on, of either family.
    type Broker: Broker + 'static;
}

impl<B: Broker + 'static, Routes, C, Layers, Pipe> RouterBroker
    for Router<B, Routes, C, Layers, Pipe>
{
    type Broker = B;
}

/// The live publisher the deferred-retry position's policy pairs into: what fixes the per-message
/// options its transforms write.
type RetryLive<Policy, B> = <Policy as PublishPolicy<Connected<B>>>::Live;

/// What one registration's retry transforms read: the broker's typed per-delivery context of the
/// delivery being retried.
type RetryCx<Head, B> = <Head as RouteSubscription<B>>::Context;

/// The plain copy path of the registration's descriptor.
type PlainPathOf<Head, B> = <<Head as RouteSubscription<B>>::Copies as CopyPath>::Path;

/// What the position offers a transform on this registration: the naming right only where the
/// descriptor addresses nothing and the mount site named nothing.
type RetryOfferOf<Head, B, Dest> = <PlainPathOf<Head, B> as RetryOffer<Dest>>::Offer;

/// The most the mount site's transforms do to the destination, projected against the publisher
/// they run over.
type RetryUse<Transforms, Policy, B, Head> =
    <Transforms as RetryStackUse<RetryLive<Policy, B>, RetryCx<Head, B>>>::Destination;

/// The policy the position pairs: the one the mount site named, narrowed to plain sending where
/// its transforms name the destination.
type RetryPolicy<Transforms, Policy, B, Head> =
    <RetryUse<Transforms, Policy, B, Head> as NarrowToUse<Policy>>::Out;

/// Whether the registration says where its copies go, folded out of what the position offered and
/// what its transforms declared.
type RetrySettled<Head, B, Dest, Transforms, Policy> =
    <RetryOfferOf<Head, B, Dest> as SettlesDestination<RetryUse<Transforms, Policy, B, Head>>>::Settled;

/// The live publisher that narrowed policy pairs into.
type RetryWire<Transforms, Policy, B, Head> =
    <RetryPolicy<Transforms, Policy, B, Head> as PublishPolicy<Connected<B>>>::Live;

/// Wires the deferred-retry position onto the registration a router grew last: the tail of
/// `.out(Retry, policy)` on a mount chain, after the chain committed its registration.
///
/// This is where the position's attachment resolves into what the runtime pairs - the policy and
/// the transform stack that runs against the delivery being retried - and where the two are
/// erased into the pairing the starter takes. It is also where the destination is settled: a
/// descriptor that addresses its own copies, a `.to(name)`, or a transform that names one per
/// delivery, and a registration with none of the three does not compile. Machinery; never named
/// directly.
#[doc(hidden)]
pub trait AttachRetry<Attachment, Dest>: Sized {
    /// The router with that registration's retry position bound.
    type Out;

    /// Wires it.
    fn attach_retry(self, slot: Attachment, destination: Option<NameText>) -> Self::Out;
}

impl<B, Head, Tail, C, Layers, Pipe, Policy, Transforms, Enc, Dest>
    AttachRetry<OutAttachment<Retry, Policy, Transforms, Enc>, Dest>
    for Router<B, (Head, Tail), C, Layers, Pipe>
where
    B: Broker + 'static,
    Head: RetryOpen + RouteMetadata + RouteSubscription<B, Context: MaybeSendSync + 'static>,
    // The descriptor decides whether there is a publisher of this process's to name at all: where
    // the broker moves the delivery itself, this is the bound that refuses the position and names
    // the descriptor.
    PlainPathOf<Head, B>:
        PublishesCopiesHere<<Head as RouteSubscription<B>>::Source> + RetryOffer<Dest>,
    // And whether the mount site still owes a destination: the offer is `Names` only where
    // nothing has declared one, and then a naming transform is what has to declare it. The answer
    // rides the route, so the commit refuses a chain that says nothing.
    RetryOfferOf<Head, B, Dest>: SettlesDestination<RetryUse<Transforms, Policy, B, Head>>,
    C: Clone,
    // A local chain's pipeline is not one: its registrations bind the position in `fold_retry`.
    Pipe: Clone + PublishPipeline + 'static,
    Enc: SlotCodec<C>,
    Policy: PublishPolicy<Connected<B>>,
    Transforms: RetryStackUse<RetryLive<Policy, B>, RetryCx<Head, B>>
        + PublishTransform<
            ForReply<RetryCx<Head, B>>,
            <RetryWire<Transforms, Policy, B, Head> as Publisher>::Options,
        > + MaybeSend
        + MaybeSync
        + 'static,
    // `FitsOffer` is the other half of the same rule: a transform may name the destination only
    // where the position offers the right, so a declared destination and a naming transform are
    // mutually exclusive, as they are on a reply.
    RetryUse<Transforms, Policy, B, Head>: NarrowToUse<Policy>
        + NamesDestination
        + FitsOffer<RetryOfferOf<Head, B, Dest>, Reads, Retry>,
    RetryPolicy<Transforms, Policy, B, Head>: PublishPolicy<Connected<B>, Live: Publisher + MaybeSendSync + 'static>
        + MaybeSend
        + 'static,
{
    type Out = Router<
        B,
        (
            RetriedRoute<
                Head,
                B,
                RetryCx<Head, B>,
                RetryParts<RetryPolicy<Transforms, Policy, B, Head>, Transforms>,
                RetrySettled<Head, B, Dest, Transforms, Policy>,
            >,
            Tail,
        ),
        C,
        Layers,
        Pipe,
    >;

    fn attach_retry(
        self,
        slot: OutAttachment<Retry, Policy, Transforms, Enc>,
        destination: Option<NameText>,
    ) -> Self::Out {
        // The copy carries the delivery's own bytes, so the codec the chain resolved here encodes
        // nothing and is dropped; what is kept is the policy and the transforms.
        let (policy, transforms, _codec) = slot.into_parts();
        let policy = <RetryUse<Transforms, Policy, B, Head> as NarrowToUse<Policy>>::narrow(policy);
        #[cfg_attr(not(ruststream_alloc), allow(unused_mut))]
        let (mut head, tail) = self.routes;
        // A destination named here is traffic to a channel of the service, so the document
        // reports it the way it reports a dead-letter one. A descriptor that takes its copies
        // back at its own address names nothing and adds no channel: that address is the
        // subscription's, which the document already carries.
        #[cfg(ruststream_alloc)]
        if let Some(destination) = destination.clone() {
            head.metadata_mut()
                .declare_copy(destination, OutgoingKind::RetryCopy);
        }
        Router {
            routes: (
                RetriedRoute::new(
                    head,
                    RetryParts::new(policy, transforms),
                    destination,
                    <RetryUse<Transforms, Policy, B, Head> as NamesDestination>::NAMES,
                ),
                tail,
            ),
            codec: self.codec,
            layers: self.layers,
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }
}

/// What one bound slot contributes to the document: what its policy and codec say about each
/// destination its marker declares. Produced by
/// [`OutAttachment::describe`](crate::OutAttachment) at the commit, before wiring
/// consumes the attachment.
#[cfg(ruststream_alloc)]
pub(super) type SlotDescription = Vec<(NameText, PublishDescription)>;

#[cfg(ruststream_alloc)]
impl<B, Head, Tail, C, Layers, Pipe> Router<B, (Head, Tail), C, Layers, Pipe>
where
    Head: RouteMetadata,
{
    /// Writes what each bound slot says onto the entries its marker declared, on the route the
    /// commit just added.
    pub(super) fn describing_slots(mut self, slots: &[SlotDescription]) -> Self {
        let meta = self.routes.0.metadata_mut();
        for described in slots {
            meta.describe_slot(described);
        }
        self
    }
}

/// Wires the registration's retry declaration onto the route a router grew last: the tail of
/// `.max_attempts(..)` and `.dead_letter(..)` on a mount chain, after the chain committed its
/// registration.
///
/// The declaration reaches two places from here. The generated document gains a channel the
/// registration publishes to, because a dead-lettered delivery leaves the service; and the route
/// gains the declaration itself, which the runtime hands the subscription descriptor at startup.
/// Machinery; never named directly.
#[doc(hidden)]
pub trait AttachDeclaration<Dead>: Sized {
    /// The router with that registration's declaration wired.
    type Out;

    /// Wires it.
    fn attach_declaration(self, declaration: RetryDeclaration) -> Self::Out;
}

impl<B, Head, Tail, C, Layers, Pipe, Dead> AttachDeclaration<Dead>
    for Router<B, (Head, Tail), C, Layers, Pipe>
where
    Head: RetryOpen + RouteMetadata,
{
    type Out = Router<B, (DeclaredRoute<Head, Dead>, Tail), C, Layers, Pipe>;

    fn attach_declaration(self, declaration: RetryDeclaration) -> Self::Out {
        #[cfg_attr(not(ruststream_alloc), allow(unused_mut))]
        let (mut head, tail) = self.routes;
        // A dead-lettered delivery is the registration's input leaving the service, so the
        // document reports it under the input's own schema on the declared channel.
        #[cfg(ruststream_alloc)]
        if let Some(destination) = declaration.dead_letter() {
            head.metadata_mut()
                .declare_copy(destination.to_owned().into(), OutgoingKind::DeadLetter);
        }
        // The declaration itself rides the metadata too: the cap is what the document reports
        // next to the dead-letter channel, and a cap without a destination is still a fact
        // about the registration.
        #[cfg(ruststream_alloc)]
        {
            head.metadata_mut().retry = declaration.clone();
        }
        Router {
            routes: (DeclaredRoute::new(head, declaration), tail),
            codec: self.codec,
            layers: self.layers,
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }
}

// A merged router's list was judged with its own pipeline. Its replies and copies also run the
// layers of the router that holds it, and that pairing is asked at startup, because the merged
// list may be an opaque `impl RouterDef`.
impl<B, Routes, C, Layers, Pipe, Outer, OuterPipe, Via> PublishesUnder<Outer, OuterPipe, Via>
    for Router<B, Routes, C, Layers, Pipe>
where
    B: Broker,
    Outer: Broker,
{
}

// A whole router answers when its registrations do.
impl<B: Broker, Routes: RetryDestinationsDeclared, C, Layers, Pipe> RetryDestinationsDeclared
    for Router<B, Routes, C, Layers, Pipe>
{
}

// And its own list is judged where the router itself becomes a `RouterDef`.
impl<B, Routes, C, Layers, Pipe, Outer, Via> AttemptsCounted<Outer, Via>
    for Router<B, Routes, C, Layers, Pipe>
where
    B: Broker,
    Outer: Broker,
{
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

/// Composes the mount-time global stack (outer) with a router's own layer stack (inner), owned
/// so publishing mounts can carry the composition into their startup pairing closures.
#[derive(Clone)]
#[cfg(ruststream_alloc)]
struct ComposedBlanket<Outer, Inner> {
    outer: Outer,
    inner: Inner,
}

#[cfg(ruststream_alloc)]
impl<Outer: BlanketLayer, Inner: BlanketLayer> BlanketLayer for ComposedBlanket<Outer, Inner> {
    fn apply<M, C, S, H>(&self, handler: H) -> impl Handler<M, C, S> + 'static
    where
        M: MaybeSendSync + 'static,
        C: MaybeSend + 'static,
        S: MaybeSendSync + 'static,
        H: Handler<M, C, S> + 'static,
    {
        self.outer
            .apply::<M, C, S, _>(self.inner.apply::<M, C, S, _>(handler))
    }
}

// A reply travels this router's publish layers and then the ones it is mounted under, so the
// pipeline handed down is this router's laid over the caller's. Retry copies and dead letters
// take the same one.
#[cfg(ruststream_alloc)]
impl<B, Routes, C, Layers, Pipe, State, RetryPipeline> RouterDef<B, State, RetryPipeline>
    for Router<B, Routes, C, Layers, Pipe>
where
    B: Broker + 'static,
    Routes: RouterDef<B, State, <Pipe as OverPipeline>::Layers>,
    Layers: BlanketLayer + Clone + MaybeSendSync + 'static,
    Pipe: OverPipeline,
{
    fn mount<G, PP, Sink>(self, global: &G, pipeline: &PP, sink: &mut Sink)
    where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
    {
        let replies = self.pipeline.over(pipeline);
        mount_under(global, self.layers, self.routes, &replies, sink);
    }
}

/// Mounts `routes` under the global stack with a router's own layers inside it.
#[cfg(ruststream_alloc)]
fn mount_under<B, State, RetryPipeline, Routes, G, Layers, PP, Sink>(
    global: &G,
    layers: Layers,
    routes: Routes,
    pipeline: &PP,
    sink: &mut Sink,
) where
    B: Broker + 'static,
    Routes: RouterDef<B, State, RetryPipeline>,
    G: BlanketLayer + Clone + MaybeSendSync + 'static,
    Layers: BlanketLayer + Clone + MaybeSendSync + 'static,
    PP: PublishPipeline + Clone + MaybeSend + 'static,
    Sink: MountSink<B, State>,
{
    let composed = ComposedBlanket {
        outer: global.clone(),
        inner: layers,
    };
    routes.mount(&composed, pipeline, sink);
}

#[cfg(ruststream_alloc)]
impl<B, Routes, C, Layers, Pipe> Router<B, Routes, C, Layers, Pipe>
where
    B: Broker + 'static,
    Layers: BlanketLayer + Clone + MaybeSendSync + 'static,
{
    /// Mounts a scope's chain, whose publish pipeline is already the whole path: the app's
    /// layers are in it. Machinery.
    #[doc(hidden)]
    pub fn mount_scope<State, G, Sink>(self, global: &G, sink: &mut Sink)
    where
        Routes: RouterDef<B, State, Pipe>,
        Pipe: PublishPipeline + Clone + MaybeSend + 'static,
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        Sink: MountSink<B, State>,
    {
        mount_under(global, self.layers, self.routes, &self.pipeline, sink);
    }
}

#[cfg(ruststream_alloc)]
impl<B, Routes, C, Layers, Pipe> RouterHandlers for Router<B, Routes, C, Layers, Pipe>
where
    Routes: RouterHandlers,
{
    fn collect_handlers(&self, out: &mut Vec<HandlerMetadata>) {
        self.routes.collect_handlers(out);
    }
}

// Lets a whole router be a single registration inside another router's list (`Router::merge`).
#[cfg(ruststream_alloc)]
impl<B, Routes, C, Layers, Pipe, State> MountRoute<B, State> for Router<B, Routes, C, Layers, Pipe>
where
    B: Broker + 'static,
    Routes: RouterDef<B, State, <Pipe as OverPipeline>::Layers>,
    Layers: BlanketLayer + Clone + MaybeSendSync + 'static,
    Pipe: OverPipeline,
{
    // A whole router is many registrations, each with its own context; nothing here reads one.
    type Context = ();
    type Copies = BrokerMoves;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        // A whole router is many registrations, and a retry position or declaration belongs to
        // one, so neither binds here: `RetryOpen` is not implemented for a router.
        _setup: RetrySetup<B, (), Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
    {
        RouterDef::<B, State>::mount(self, global, pipeline, sink);
    }
}

// Lets a merged router contribute its registrations' metadata to the outer router's `handlers()`.
#[cfg(ruststream_alloc)]
impl<B, Routes, C, Layers, Pipe> RouteMeta for Router<B, Routes, C, Layers, Pipe>
where
    Routes: RouterHandlers,
{
    fn collect(&self, out: &mut Vec<HandlerMetadata>) {
        self.routes.collect_handlers(out);
    }
}
