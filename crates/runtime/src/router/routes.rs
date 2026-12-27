//! The registration list: route types, the per-route mount trait and [`RouterDef`].

#[cfg(ruststream_alloc)]
use alloc::sync::Arc;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use ruststream_core::NameText;
#[cfg(ruststream_alloc)]
use ruststream_core::{MaybeSend, MaybeSendSync};

#[cfg(ruststream_alloc)]
use crate::{BatchSubscriber, BuildContext, Settle, Subscriber};
use crate::{Broker, Connected, SubscriptionSource};

#[cfg(ruststream_alloc)]
use crate::BrokerMoves;
use crate::Meta;
#[cfg(ruststream_alloc)]
use crate::batch::BatchHandler;
use crate::dispatch::Workers;
use crate::failure::FailurePolicies;
#[cfg(ruststream_alloc)]
use crate::handler::Handler;
#[cfg(ruststream_alloc)]
use crate::metadata::HandlerMetadata;
#[cfg(ruststream_alloc)]
use crate::middleware::BlanketLayer;
#[cfg(ruststream_alloc)]
use crate::publish::{PublishIdentity, PublishPipeline};
#[cfg(ruststream_alloc)]
use crate::redelivery::DefaultCopies;
#[cfg(ruststream_alloc)]
use crate::redelivery::open_subscription;
#[cfg(ruststream_alloc)]
use crate::redelivery::{
    BoundRetry, CopyPathAddress, CopyPathPairing, RetrySetup, RetrySlot, ScopeDelivery,
};
use crate::redelivery::{CopiesThrough, CountSource, RetryParts};
use crate::retry::RetryOpen;
use crate::retry::{Absent, DestinationDeclared};
use crate::{CopyPath, RetryDeclaration};

#[cfg(ruststream_alloc)]
use super::head::{Plain, PoisonAt};
#[cfg(ruststream_alloc)]
use super::mount_sink::MountSink;
#[cfg(ruststream_alloc)]
use super::{SourceBatch, SourceMessage};

/// One subscription registration: a source plus the handler it dispatches to. An implementation
/// detail of [`Router`](crate::Router)'s registration list.
///
/// `Cx` is the broker's typed per-delivery context the handler reads, carried so a definition
/// with a context of its own mounts on a router as it does on a scope.
#[doc(hidden)]
#[derive(Debug)]
pub struct SubscribeRoute<S, H, Cx = ()> {
    pub(super) source: S,
    pub(super) handler: H,
    pub(super) meta: Meta,
    pub(super) policies: FailurePolicies,
    pub(super) workers: Workers,
    pub(super) _context: PhantomData<fn() -> Cx>,
}

/// One registration bound to an already-created subscriber. An implementation detail of
/// [`Router`](crate::Router).
#[doc(hidden)]
#[derive(Debug)]
#[cfg_attr(
    not(ruststream_alloc),
    expect(
        dead_code,
        reason = "the one-task fold mounts this registration form in a later piece; the multi-thread mount reads it"
    )
)]
pub struct HandleRoute<S, H> {
    pub(super) subscriber: S,
    pub(super) handler: H,
    pub(super) meta: Meta,
    pub(super) policies: FailurePolicies,
}

/// One batch-subscription registration: a source plus the batch handler consuming its batches.
/// An implementation detail of [`Router`](crate::Router)'s registration list.
///
/// `Cx` is the broker's subscription-scoped batch context the handler reads, carried explicitly
/// because the adapter handlers are generic over it.
#[doc(hidden)]
#[derive(Debug)]
pub struct BatchRoute<S, H, Cx = (), Size = ()> {
    pub(super) source: S,
    pub(super) handler: H,
    pub(super) meta: Meta,
    pub(super) policies: FailurePolicies,
    pub(super) workers: Workers,
    /// The size the subscription opens its batches at, from the registration's `batch(n)`.
    pub(super) batch_size: NonZeroUsize,
    pub(super) _context: PhantomData<fn() -> Cx>,
    /// The size as a type: `BatchSize<N>` without `alloc`, `()` with it.
    pub(super) _size: PhantomData<fn() -> Size>,
}

#[cfg(ruststream_alloc)]
/// One mountable registration: applies the global blanket layer to its handler and registers it.
/// `State` is the app's shared-state type, threaded so a route only mounts on a sink whose state type
/// its handler matches (a state-agnostic handler matches any).
///
/// `setup` is what the mount chain declared about this registration's retries: the publisher a
/// `.out(Retry, policy)` named, erased against the broker, and the cap and destination the
/// declaration steps carried. A registration that named no publisher gets the broker's default
/// here. Either way the copy travels `pipeline`, the one the registration's replies travel.
pub(super) trait MountRoute<B: Broker, State> {
    /// The broker's typed per-delivery context this registration's handler reads, which is also
    /// what a transform on its retry position reads.
    type Context;

    /// The plain copy path of the descriptor this registration mounts on, which pairs the
    /// broker's default retry publisher where the mount site named none.
    type Copies: CopyPathPairing<B, Self::Context>;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Self::Context, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
        Slot: RetrySlot<B, Self::Context, Self::Copies>;
}

/// The subscription descriptor one registration mounts on, read off its route so the mount chain
/// can ask what that descriptor declares about its retry copies. Machinery; never named directly.
#[doc(hidden)]
pub trait RouteSubscription<B: Broker> {
    /// The descriptor, carried so a compile error about the copy path can name it.
    type Source;

    /// What it declares: [`AddressedCopies`](crate::AddressedCopies),
    /// [`NamedCopies`](crate::NamedCopies) or [`BrokerMoves`](crate::BrokerMoves).
    type Copies: CopyPath;

    /// The broker's typed per-delivery context the registration's handler reads.
    type Context;

    /// The descriptor the registration mounts on.
    fn descriptor(&self) -> &Self::Source;
}

/// Every registration of this router says where its retry copies go.
///
/// A route says so unless it bound the deferred-retry position on a descriptor that addresses
/// nothing and then named no destination. The chain asks for it where it commits, at `.build()`
/// or at the next `.include(..)`. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this registration does not say where its retry copies go",
    label = "the subscription descriptor of `{Self}` addresses none, and nothing here names a \
             destination",
    note = "one such subscription reads many destinations (a wildcard subject, an MQTT filter, a \
            Pulsar pattern, a list of topics), so the descriptor names none of them",
    note = "name one with `.out_retry(policy).to(\"orders\")`, or compose a publish transform \
            declaring `Destination = Names`, which reads the delivery being retried and names one \
            per delivery"
)]
pub trait RetryDestinationsDeclared {}

/// A registration that declares a cap or a dead letter has something that counts its deliveries.
///
/// `Via` is the publisher the mount site named for the retry copies, which a declaration under it
/// is judged by. The route list asks it where it becomes a [`RouterDef`], so the whole chain is
/// written by then. Machinery; never named directly.
#[doc(hidden)]
pub trait AttemptsCounted<B: Broker, Via> {
    /// Why this value of the descriptor keeps no count, where it has such a mode; `None` on a
    /// registration that declared neither, which is not asked.
    fn uncounted(&self) -> Option<&'static str>;
}

/// What the registration publishes (its reply, its retry copies and dead letters) fits the publish
/// layers of `Pipe`. `Via` is as in [`AttemptsCounted`]. Machinery.
#[doc(hidden)]
pub trait PublishesUnder<B: Broker, Pipe, Via> {}

/// Implements [`PublishesUnder`] for the routes whose copies alone run the publish layers.
macro_rules! impl_copies_under {
    ($([$($extra:tt)*] $route:ty),+ $(,)?) => {$(
        impl<__Broker, __Pipe, __Via, $($extra)*>
            $crate::router::PublishesUnder<__Broker, __Pipe, __Via> for $route
        where
            __Broker: $crate::Broker,
            $route: $crate::router::RouteSubscription<__Broker>,
            <<$route as $crate::router::RouteSubscription<__Broker>>::Copies as $crate::CopyPath>::Path:
                $crate::CopiesUnder<
                    __Broker,
                    __Pipe,
                    __Via,
                    <$route as $crate::router::RouteSubscription<__Broker>>::Source,
                >,
        {
        }
    )+};
}

pub(super) use impl_copies_under;

impl_copies_under!(
    [S, H, Cx] SubscribeRoute<S, H, Cx>,
    [S, H, Cx, Size] BatchRoute<S, H, Cx, Size>,
);

impl<B: Broker, Pipe, Via, S, H> PublishesUnder<B, Pipe, Via> for HandleRoute<S, H> {}

impl<Route, Dead, B, Pipe, Via> PublishesUnder<B, Pipe, Via> for DeclaredRoute<Route, Dead>
where
    B: Broker,
    Route: PublishesUnder<B, Pipe, Via>,
{
}

impl<Route, B: Broker, Cx, Policy, Stack, Settled, Pipe, Via> PublishesUnder<B, Pipe, Via>
    for RetriedRoute<Route, B, Cx, RetryParts<Policy, Stack>, Settled>
where
    Route: PublishesUnder<B, Pipe, CopiesThrough<Policy>>,
{
}

/// Implements both for the routes that carry neither a retry position nor a declaration of their
/// own: their destination is the descriptor's business, and the runtime reports one that cannot
/// answer at startup.
macro_rules! impl_plain_route {
    ($([$($extra:tt)*] $route:ty),+ $(,)?) => {$(
        impl<$($extra)*> $crate::router::RetryDestinationsDeclared for $route {}

        impl<__Broker: $crate::Broker, __Via, $($extra)*>
            $crate::router::AttemptsCounted<__Broker, __Via> for $route
        {
            fn uncounted(&self) -> Option<&'static str> {
                None
            }
        }
    )+};
}

pub(super) use impl_plain_route;

impl_plain_route!(
    [S, H, Cx] SubscribeRoute<S, H, Cx>,
    [S, H, Cx, Size] BatchRoute<S, H, Cx, Size>,
    [S, H] HandleRoute<S, H>,
);

impl<Route, Dead> RetryDestinationsDeclared for DeclaredRoute<Route, Dead> {}

impl<Route, Dead, B, Via> AttemptsCounted<B, Via> for DeclaredRoute<Route, Dead>
where
    B: Broker,
    Route: AttemptsCounted<B, Via> + RouteSubscription<B>,
    Route::Copies: CountSource<B, Via, Route::Source>,
{
    fn uncounted(&self) -> Option<&'static str> {
        <Route::Copies as CountSource<B, Via, Route::Source>>::uncounted(self.route.descriptor())
    }
}

impl<Route, B: Broker, Cx, Policy, Stack, Settled, Via> AttemptsCounted<B, Via>
    for RetriedRoute<Route, B, Cx, RetryParts<Policy, Stack>, Settled>
where
    Route: AttemptsCounted<B, CopiesThrough<Policy>>,
{
    fn uncounted(&self) -> Option<&'static str> {
        self.route.uncounted()
    }
}

// The registration that bound the position answered when it was wired: see `AttachRetry`.
impl<Route, B: Broker, Cx, Parts> RetryDestinationsDeclared
    for RetriedRoute<Route, B, Cx, Parts, DestinationDeclared>
{
}

// An empty list, and one whose head and tail both answer.
impl RetryDestinationsDeclared for () {}

impl<Head, Tail> RetryDestinationsDeclared for (Head, Tail)
where
    Head: RetryDestinationsDeclared,
    Tail: RetryDestinationsDeclared,
{
}

/// One registration's metadata, reachable while the router still holds the route: how a
/// declaration writes its dead-letter destination into the `AsyncAPI` document. Machinery; never
/// named directly.
#[doc(hidden)]
pub trait RouteMetadata {
    /// The metadata this registration was built with.
    fn metadata_mut(&mut self) -> &mut Meta;
}

/// One registration with the deferred-retry position bound: the route, plus the pairing the
/// mount site's policy owes.
///
/// The wrapper is what makes the position bindable once - a bound registration is no longer
/// [`RetryOpen`], so a second `.out(Retry, ..)` has nothing to bind - and it keeps the pairing out
/// of every route type: a route that binds nothing carries nothing.
#[doc(hidden)]
#[cfg_attr(
    not(ruststream_alloc),
    expect(
        dead_code,
        reason = "the one-task fold mounts this registration form in a later piece; the multi-thread mount reads it"
    )
)]
pub struct RetriedRoute<Route, B: Broker, Cx, Parts, Settled = DestinationDeclared> {
    route: Route,
    retry: Parts,
    destination: Option<NameText>,
    named_per_delivery: bool,
    _settled: PhantomData<fn() -> Settled>,
    _registration: PhantomData<fn() -> (B, Cx)>,
}

impl<Route, B: Broker, Cx, Parts, Settled> RetriedRoute<Route, B, Cx, Parts, Settled> {
    pub(super) fn new(
        route: Route,
        retry: Parts,
        destination: Option<NameText>,
        named_per_delivery: bool,
    ) -> Self {
        Self {
            route,
            retry,
            destination,
            named_per_delivery,
            _settled: PhantomData,
            _registration: PhantomData,
        }
    }
}

/// One registration carrying the retry declaration its mount chain made: the route, plus the cap
/// and the destination that reach the subscription descriptor at startup.
///
/// The wrapper is what makes each declaration step bindable once and what keeps the declaration
/// out of every route type: a route that declares nothing carries nothing.
#[doc(hidden)]
#[derive(Debug)]
pub struct DeclaredRoute<Route, Dead = Absent> {
    pub(super) route: Route,
    pub(super) declaration: RetryDeclaration,
    _dead_letter: PhantomData<fn() -> Dead>,
}

impl<Route, Dead> DeclaredRoute<Route, Dead> {
    pub(super) fn new(route: Route, declaration: RetryDeclaration) -> Self {
        Self {
            route,
            declaration,
            _dead_letter: PhantomData,
        }
    }
}

#[cfg(ruststream_alloc)]
impl<Route: RouteMeta, Dead> RouteMeta for DeclaredRoute<Route, Dead> {
    fn collect(&self, out: &mut Vec<HandlerMetadata>) {
        self.route.collect(out);
    }
}

impl<Route: RouteMetadata, Dead> RouteMetadata for DeclaredRoute<Route, Dead> {
    fn metadata_mut(&mut self) -> &mut Meta {
        self.route.metadata_mut()
    }
}

impl<Route: RetryOpen, Dead> RetryOpen for DeclaredRoute<Route, Dead> {}

impl<B: Broker, Route: RouteSubscription<B>, Dead> RouteSubscription<B>
    for DeclaredRoute<Route, Dead>
{
    type Source = Route::Source;
    type Copies = Route::Copies;
    type Context = Route::Context;

    fn descriptor(&self) -> &Route::Source {
        self.route.descriptor()
    }
}

#[cfg(ruststream_alloc)]
// The wrapped route mounts as it always does, with the declaration the mount site made: this is
// the one place a declaration reaches the sink.
impl<B, Route, State, Dead> MountRoute<B, State> for DeclaredRoute<Route, Dead>
where
    B: Broker + 'static,
    Route: MountRoute<B, State>,
{
    type Context = Route::Context;
    type Copies = Route::Copies;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Route::Context, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
        Slot: RetrySlot<B, Route::Context, Route::Copies>,
    {
        self.route.mount_one(
            global,
            pipeline,
            sink,
            setup.with_declaration(self.declaration),
        );
    }
}

// The pairing is a closure with nothing to print, so the wrapper renders as the route it carries.
impl<Route: fmt::Debug, B: Broker, Cx, Parts, Settled> fmt::Debug
    for RetriedRoute<Route, B, Cx, Parts, Settled>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetriedRoute")
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}

#[cfg(ruststream_alloc)]
impl<Route: RouteMeta, B: Broker, Cx, Parts, Settled> RouteMeta
    for RetriedRoute<Route, B, Cx, Parts, Settled>
{
    fn collect(&self, out: &mut Vec<HandlerMetadata>) {
        self.route.collect(out);
    }
}

impl<Route: RouteMetadata, B: Broker, Cx, Parts, Settled> RouteMetadata
    for RetriedRoute<Route, B, Cx, Parts, Settled>
{
    fn metadata_mut(&mut self) -> &mut Meta {
        self.route.metadata_mut()
    }
}

#[cfg(ruststream_alloc)]
// The wrapped route mounts as it always does, with the pairing the mount site bound: this is the
// one place a `Some` reaches the sink.
impl<B, Route, State, Cx, Parts, Settled> MountRoute<B, State>
    for RetriedRoute<Route, B, Cx, Parts, Settled>
where
    B: Broker + 'static,
    Route: MountRoute<B, State, Context = Cx>,
    Parts: BoundRetry<B, Cx>,
{
    type Context = Cx;
    type Copies = Route::Copies;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Cx, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
    {
        self.route.mount_one(
            global,
            pipeline,
            sink,
            setup.with_publisher(self.retry, self.destination, self.named_per_delivery),
        );
    }
}

/// Implements [`RetryOpen`] for the routes a mount site produces: none has bound the
/// deferred-retry position, which is what `.out(Retry, policy)` asks.
macro_rules! impl_retry_open {
    ($($route:ident<$($param:ident),+>),+ $(,)?) => {$(
        impl<$($param),+> RetryOpen for $route<$($param),+> {}
    )+};
}

impl_retry_open!(SubscribeRoute<S, H, Cx>, BatchRoute<S, H, Cx, Size>);

/// Implements [`RouteMetadata`] for the routes that carry their metadata in a `meta` field, which
/// is every route a mount site produces.
macro_rules! impl_route_metadata {
    ($($route:ident<$($param:ident),+>),+ $(,)?) => {$(
        impl<$($param),+> RouteMetadata for $route<$($param),+> {
            fn metadata_mut(&mut self) -> &mut Meta {
                &mut self.meta
            }
        }
    )+};
}

impl_route_metadata!(
    SubscribeRoute<S, H, Cx>,
    BatchRoute<S, H, Cx, Size>,
    HandleRoute<S, H>,
);

/// Reads the subscription's declarations off the routes that mount on a descriptor.
macro_rules! impl_route_subscription {
    ($($route:ident<$source:ident, $handler:ident, $context:ident>),+ $(,)?) => {$(
        impl<B, $source, $handler, $context> RouteSubscription<B>
            for $route<$source, $handler, $context>
        where
            B: Broker,
            $source: SubscriptionSource<Connected<B>>,
        {
            type Source = $source;
            type Copies = <$source as SubscriptionSource<Connected<B>>>::Copies;
            type Context = $context;

            fn descriptor(&self) -> &$source {
                &self.source
            }
        }
    )+};
}

impl_route_subscription!(SubscribeRoute<S, H, Cx>);

impl<B, S, H, Cx, Size> RouteSubscription<B> for BatchRoute<S, H, Cx, Size>
where
    B: Broker,
    S: SubscriptionSource<Connected<B>>,
{
    type Source = S;
    type Copies = <S as SubscriptionSource<Connected<B>>>::Copies;
    type Context = Cx;

    fn descriptor(&self) -> &S {
        &self.source
    }
}

/// One registration's `AsyncAPI` metadata, collected independently of the app state type (so
/// [`Router::handlers`](crate::Router::handlers) works whatever state the handlers read).
#[cfg(ruststream_alloc)]
pub(super) trait RouteMeta {
    fn collect(&self, out: &mut Vec<HandlerMetadata>);
}

#[cfg(ruststream_alloc)]
impl<S, H, Cx> RouteMeta for SubscribeRoute<S, H, Cx> {
    fn collect(&self, out: &mut Vec<HandlerMetadata>) {
        out.push(self.meta.clone());
    }
}

#[cfg(ruststream_alloc)]
impl<S, H, Cx, Size> RouteMeta for BatchRoute<S, H, Cx, Size> {
    fn collect(&self, out: &mut Vec<HandlerMetadata>) {
        out.push(self.meta.clone());
    }
}

#[cfg(ruststream_alloc)]
impl<S, H> RouteMeta for HandleRoute<S, H> {
    fn collect(&self, out: &mut Vec<HandlerMetadata>) {
        out.push(self.meta.clone());
    }
}

#[cfg(ruststream_alloc)]
impl<B, S, H, Cx, State> MountRoute<B, State> for SubscribeRoute<S, H, Cx>
where
    B: Broker + 'static,
    S: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    S::Subscriber: MaybeSend + 'static,
    <S::Copies as CopyPath>::Path: CopyPathPairing<B, Cx> + CopyPathAddress<Connected<B>, S>,
    SourceMessage<B, S>: Settle + 'static,
    Cx: BuildContext<SourceMessage<B, S>> + MaybeSendSync + 'static,
    State: MaybeSendSync + 'static,
    H: Handler<SourceMessage<B, S>, Cx, State> + 'static,
{
    type Context = Cx;
    type Copies = <S::Copies as CopyPath>::Path;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Cx, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
        Slot: RetrySlot<B, Cx, <S::Copies as CopyPath>::Path>,
    {
        // The apply-and-push tail: the app's stack wraps through `BlanketLayer::apply`, whose
        // return type cannot be named, so this one step stays here rather than in a helper.
        let handler = global.apply::<SourceMessage<B, S>, Cx, State, H>(self.handler);
        let mut meta = self.meta;
        let setup = setup.resolve::<<S::Copies as CopyPath>::Path>(&mut meta);
        let source = self.source;
        let copies = pipeline.clone();
        // Applied here, at mount: the runner's own application below is the identity.
        sink.push_mounted(
            meta,
            self.policies,
            self.workers,
            handler,
            async move |connected: Arc<Connected<B>>, scope: Arc<ScopeDelivery>, name: Arc<str>| {
                let connected = connected.as_ref();
                open_subscription::<B, _, _, _, _>(source, connected, &scope, &name, setup, copies)
                    .await
            },
        );
    }
}

#[cfg(ruststream_alloc)]
impl<B, S, H, Cx, Size, State> MountRoute<B, State> for BatchRoute<S, H, Cx, Size>
where
    B: Broker + 'static,
    S: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    S::Subscriber: BatchSubscriber + MaybeSend + 'static,
    <S::Copies as CopyPath>::Path: CopyPathPairing<B, Cx> + CopyPathAddress<Connected<B>, S>,
    SourceMessage<B, S>: Settle + 'static,
    Cx: crate::BuildBatchContext<SourceMessage<B, S>> + MaybeSendSync + 'static,
    State: MaybeSendSync + 'static,
    H: BatchHandler<SourceBatch<B, S>, Cx, State> + 'static,
{
    type Context = Cx;
    type Copies = <S::Copies as CopyPath>::Path;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        _global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Cx, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
        Slot: RetrySlot<B, Cx, <S::Copies as CopyPath>::Path>,
    {
        // Per-message layers cannot wrap a whole-batch handler, so neither the app-global stack
        // nor the router's own layers apply to batch registrations.
        let mut meta = self.meta;
        let setup = setup.resolve::<<S::Copies as CopyPath>::Path>(&mut meta);
        let (source, handler) = (self.source, self.handler);
        let copies = pipeline.clone();
        sink.push_batch_mounted::<_, _, _, _, Cx, _>(
            meta,
            self.policies,
            self.workers,
            self.batch_size,
            handler,
            async move |connected: Arc<Connected<B>>, scope: Arc<ScopeDelivery>, name: Arc<str>| {
                let connected = connected.as_ref();
                open_subscription::<B, _, _, _, _>(source, connected, &scope, &name, setup, copies)
                    .await
            },
        );
    }
}

#[cfg(ruststream_alloc)]
impl<B, S, H, State> MountRoute<B, State> for HandleRoute<S, H>
where
    B: Broker + 'static,
    S: Subscriber + MaybeSend + 'static,
    S::Message: MaybeSendSync + 'static,
    State: MaybeSendSync + 'static,
    H: Handler<S::Message, (), State> + 'static,
{
    type Context = ();
    type Copies = BrokerMoves;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        _pipeline: &PP,
        sink: &mut Sink,
        _setup: RetrySetup<B, (), Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
    {
        let handler = global.apply::<S::Message, (), State, H>(self.handler);
        sink.push_handle(self.subscriber, handler, self.meta, self.policies);
    }
}
#[cfg(ruststream_alloc)]
/// A mountable group of handler registrations.
///
/// Mounting applies the app's global [`BlanketLayer`] to each handler and registers it, so the
/// app-wide [`layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.layer) stack reaches router handlers.
/// Implemented by [`Router`](crate::Router) and its internal registration list; you
/// obtain one from a builder and pass it to
/// [`include_router`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html#method.include_router). You do not implement it.
///
/// `State` is the app's shared-state type: a router whose handlers read typed state is
/// `RouterDef<B, State>` only for that `State`, while a state-agnostic router is generic over it, so it
/// mounts on any app.
///
/// A registration's retry copies and dead letters travel the publish pipeline its replies travel,
/// which [`include_router`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html#method.include_router) gives at mount.
///
/// `RetryPipeline` is the publish pipeline of whoever holds the list, the app's in a broker scope:
/// a registration that publishes over a queue without headers is accepted only where every layer
/// of it runs without them. `RouterDef<B>`, with the parameter at its
/// [`PublishIdentity`](crate::PublishIdentity) default, names what a builder function returns.
pub trait RouterDef<B: Broker, State = (), RetryPipeline = PublishIdentity>:
    PoisonAt<Mode = Plain> + RetryDestinationsDeclared
{
    /// Applies `global` to every registration and pushes it into `sink`. Called by `include_router`.
    #[doc(hidden)]
    fn mount<G, PP, Sink>(self, global: &G, pipeline: &PP, sink: &mut Sink)
    where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>;
}

/// Metadata collection over a router's registration list, independent of the app state type.
///
/// Split from [`RouterDef`] so [`Router::handlers`](crate::Router::handlers) does not have
/// to name the state type a stateful router's handlers read.
#[cfg(ruststream_alloc)]
pub trait RouterHandlers {
    /// Appends each registration's metadata, in registration order.
    #[doc(hidden)]
    fn collect_handlers(&self, out: &mut Vec<HandlerMetadata>);
}

#[cfg(ruststream_alloc)]
impl<B: Broker + 'static, State, RetryPipeline> RouterDef<B, State, RetryPipeline> for () {
    fn mount<G, PP, Sink>(self, _global: &G, _pipeline: &PP, _sink: &mut Sink)
    where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
    {
    }
}

#[cfg(ruststream_alloc)]
impl RouterHandlers for () {
    fn collect_handlers(&self, _out: &mut Vec<HandlerMetadata>) {}
}

#[cfg(ruststream_alloc)]
impl<B, Head, Tail, State, RetryPipeline> RouterDef<B, State, RetryPipeline> for (Head, Tail)
where
    B: Broker + 'static,
    Head: MountRoute<B, State>
        + RetryDestinationsDeclared
        + AttemptsCounted<B, DefaultCopies>
        + PublishesUnder<B, RetryPipeline, DefaultCopies>,
    Tail: RouterDef<B, State, RetryPipeline>,
{
    fn mount<G, PP, Sink>(self, global: &G, pipeline: &PP, sink: &mut Sink)
    where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
    {
        // Registrations are prepended, so the tail holds the earlier ones; mount it first to keep
        // registration order. A route's own retry publisher and declaration ride the route (see
        // `RetriedRoute` and `DeclaredRoute`), so the list has none of its own to hand down.
        self.1.mount(global, pipeline, sink);
        let uncounted = <Head as AttemptsCounted<B, DefaultCopies>>::uncounted(&self.0);
        self.0.mount_one(
            global,
            pipeline,
            sink,
            RetrySetup::default().with_uncounted(uncounted),
        );
    }
}

#[cfg(ruststream_alloc)]
impl<Head, Tail> RouterHandlers for (Head, Tail)
where
    Head: RouteMeta,
    Tail: RouterHandlers,
{
    fn collect_handlers(&self, out: &mut Vec<HandlerMetadata>) {
        self.1.collect_handlers(out);
        self.0.collect(out);
    }
}
