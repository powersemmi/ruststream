//! A route of the one-task fold with a dispatch plan of its runner's own: how many deliveries of
//! it run at once, and where the work it leaves behind waits, fixed in its type at the mount
//! site.
//!
//! A runner that hosts the app in one task names its plans as types (a constant worker count, a
//! constant capacity for delayed retries), so a count the runner cannot honour does not compile.
//! The step `Router::replan` wraps the registration just added in [`Dispatched`]; the
//! fold opens it like a plain registration and hands the opened parts to the plan's
//! [`OneTaskDispatch::run`].

// Written over the contract traits for a runner that polls on one thread.
#![allow(clippy::future_not_send)]

use core::cell::Cell;
use core::marker::PhantomData;
use ruststream_core::{MaybeSendSync, PlaceRoom, Places};

use crate::coop::Cooperative;
use crate::dispatch::{Delivery, EncodeRoom, Gated, HeadersAtOnce, Parks, run_sequential};
use crate::failure::{DispatchFailure, FailurePolicies};
use crate::handler::Handler;
use crate::host::{Detach, Halt, HostDetach, PrepareKept, ShutdownWait};
use crate::input::{InputKind, Materialize};
use crate::lifecycle::BoxError;
use crate::middleware::BlanketLayer;
use crate::publish::{PublishPipeline, Publishes, refused};
use crate::redelivery::{
    AppliesDeclaration, CopyPublisher, DeclaredOn, DefaultCopies, NoCopies, PairCopies,
    PrepareCopy, RetryCopies, Undeclared,
};
use crate::redelivery::{ScopeDelivery, open_local_subscription, require_count, startup_failure};
use crate::shared::{StateRef, SubscriptionName, handle_of};
use crate::typed::Typed;
use crate::{
    Broker, BuildContext, Connected, CopyPath, RetryDeclaration, Settle, Subscriber,
    SubscriptionSource,
};
use ruststream_core::PayloadBuf;

use super::builder::Router;
use super::fold::{OpenLayered, OpenedRoute, RunRoutes};
use super::local::LocalPipeline;
use super::routes::{
    AttemptsCounted, BatchRoute, DeclaredRoute, RetryDestinationsDeclared, SubscribeRoute,
};
use super::routes_inject::{BatchInjectRoute, InjectRoute};
use super::routes_publish::{BatchPublishingRoute, PublishingRoute, RawReplyRoute};

/// How an opened single-message route runs on a runner that hosts the app in one task.
///
/// A runner implements it for each plan it offers; [`SequentialPlan`] is the plain loop.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a dispatch plan of this runner",
    note = "a plan comes from the runner's own mount steps"
)]
pub trait OneTaskDispatch {
    /// What the plan keeps of its retry copies: [`NoCopies`], or
    /// [`KeepCopies`](crate::KeepCopies) for a plan with a store of its own, whose
    /// registration pairs the copy path when it opens.
    type Copies;

    /// Runs the route until `signal` stops it; `path` is the copy path its registration paired
    /// for the plan's kept copies.
    ///
    /// `parked` is the flag the route's loop sets while it is idle, for the join above the plan
    /// to read; a plan whose loop is not the whole of the route (it keeps copies of its own, say)
    /// leaves it alone.
    fn run<Sub, Body, Cx, State, Signal, Host, Path>(
        self,
        route: OneTaskRoute<Sub, Body, Cx>,
        path: Option<Path>,
        signal: Signal,
        state: StateRef<'_, State>,
        host: &Host,
        parked: &Cell<bool>,
    ) -> impl Future<Output = ()>
    where
        Sub: Subscriber,
        Body: Handler<Sub::Message, Cx, State>,
        Cx: BuildContext<Sub::Message> + MaybeSendSync + 'static,
        Signal: ShutdownWait + Halt + Clone,
        Host: Detach,
        Path: PrepareCopy<Cx>;
}

/// One opened route as a plan receives it: the subscriber, the handler with its layers applied,
/// and what each delivery runs under.
#[doc(hidden)]
#[derive(Debug)]
#[non_exhaustive]
pub struct OneTaskRoute<Sub, Body, Cx> {
    /// The opened subscription.
    pub subscriber: Sub,
    /// The handler, wrapped in the router's layers.
    pub handler: Body,
    /// The subscription's name, for diagnostics.
    pub name: SubscriptionName,
    /// What each delivery runs under.
    pub delivery: Delivery<Cx>,
    /// The registration's failure policies.
    pub policies: FailurePolicies,
    /// The name of the type the handler receives, decoded: what a diagnostic about the
    /// subscription's store of copies calls its messages. Read once when the registration opens.
    pub input: &'static str,
}

impl<Sub, Body, Cx> OneTaskRoute<Sub, Body, Cx> {
    /// Runs the route one delivery at a time, on the host the plan lends it: the plan of a route
    /// that declared no workers.
    // Not an `async fn`: the loop owns the route's publish context, so no frame of this call sits
    // between the plan and the loop.
    pub fn run_sequential<State, Signal, Lent, Park, Room>(
        self,
        signal: Signal,
        state: StateRef<'_, State>,
        host: &Lent,
        parked: Park,
        room: Room,
        places: Places<'_>,
    ) -> impl Future<Output = ()>
    where
        Room: EncodeRoom,
        Park: Parks,
        Sub: Subscriber,
        Body: Handler<Sub::Message, Cx, State>,
        Cx: BuildContext<Sub::Message> + MaybeSendSync + 'static,
        Signal: ShutdownWait + Halt + Clone,
        Lent: HostDetach<Kept: PrepareKept<Cx>, Retry: RetryCopies<Cx>>,
    {
        let failure = DispatchFailure::new(self.policies, signal.clone());
        run_sequential(
            Cooperative::new(self.subscriber),
            self.handler,
            signal,
            self.name,
            handle_of(state),
            (self.delivery, host),
            failure,
            (),
            HeadersAtOnce,
            parked,
            room,
            places,
        )
    }
}

/// The plain plan: one delivery at a time, the work it leaves to the runner's host.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default)]
pub struct SequentialPlan;

impl OneTaskDispatch for SequentialPlan {
    type Copies = NoCopies;

    // The frame owns the subscription's one place: the loop handles one delivery at a time.
    async fn run<Sub, Body, Cx, State, Signal, Host, Path>(
        self,
        route: OneTaskRoute<Sub, Body, Cx>,
        _path: Option<Path>,
        signal: Signal,
        state: StateRef<'_, State>,
        host: &Host,
        parked: &Cell<bool>,
    ) where
        Sub: Subscriber,
        Body: Handler<Sub::Message, Cx, State>,
        Cx: BuildContext<Sub::Message> + MaybeSendSync + 'static,
        Signal: ShutdownWait + Halt + Clone,
        Host: Detach,
        Path: PrepareCopy<Cx>,
    {
        let room = PlaceRoom::<1>::new();
        route
            .run_sequential(
                signal,
                state,
                host,
                parked,
                PayloadBuf::new(),
                room.places(),
            )
            .await;
    }
}

/// A registration with a dispatch plan of its runner's own.
#[doc(hidden)]
#[derive(Debug)]
pub struct Dispatched<Route, Plan> {
    pub(super) route: Route,
    pub(super) plan: Plan,
}

/// A [`Dispatched`] route, opened: the parts its plan runs.
#[doc(hidden)]
#[derive(Debug)]
pub struct OpenedDispatch<Sub, Body, Cx, Layers, Plan, Path> {
    pub(super) route: OneTaskRoute<Sub, Body, Cx>,
    pub(super) layers: Layers,
    pub(super) plan: Plan,
    pub(super) path: Option<Path>,
}

/// How many elements a registration's batch holds, as a type: `()` for a single-message route
/// and for any build with `alloc`, `BatchSize<N>` for a batch route without it. A mount step that
/// sizes a store reads it. Machinery; never named directly.
#[doc(hidden)]
pub trait BatchWidth {
    /// The batch's size as a type.
    type Size;
}

impl<S, H, Cx> BatchWidth for SubscribeRoute<S, H, Cx> {
    type Size = ();
}

impl<S, H, Cx, Size> BatchWidth for BatchRoute<S, H, Cx, Size> {
    type Size = Size;
}

impl<Source, Def, DecodeCodec, Wiring, Extra> BatchWidth
    for PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>
{
    type Size = ();
}

impl<Source, Def, DecodeCodec, Wiring, Extra, Size> BatchWidth
    for BatchPublishingRoute<Source, Def, DecodeCodec, Wiring, Extra, Size>
{
    type Size = Size;
}

impl<Source, Def, DecodeCodec, Wiring, Extra> BatchWidth
    for RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>
{
    type Size = ();
}

impl<Source, Def, DecodeCodec, Extra> BatchWidth for InjectRoute<Source, Def, DecodeCodec, Extra> {
    type Size = ();
}

impl<Source, Def, DecodeCodec, Extra, Size> BatchWidth
    for BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>
{
    type Size = Size;
}

impl<Route: BatchWidth, Dead> BatchWidth for DeclaredRoute<Route, Dead> {
    type Size = Route::Size;
}

/// A registration a runner's mount steps give a plan: a plain one, with no plan yet (`()`), or
/// one a step already planned.
#[doc(hidden)]
pub trait OneTaskPlanned: Sized {
    /// The registration without its plan.
    type Route;
    /// The plan it has: `()` for none.
    type Plan;

    /// Splits the registration from its plan.
    fn into_planned(self) -> (Self::Route, Self::Plan);
}

/// Implements [`OneTaskPlanned`] for the registrations a mount site adds: none has a plan yet.
macro_rules! impl_planless {
    ($($route:ident<$($param:ident),+>),+ $(,)?) => {$(
        impl<$($param),+> OneTaskPlanned for $route<$($param),+> {
            type Route = Self;
            type Plan = ();

            fn into_planned(self) -> (Self, ()) {
                (self, ())
            }
        }
    )+};
}

impl_planless!(
    SubscribeRoute<S, H, Cx>,
    BatchRoute<S, H, Cx, Size>,
    PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    BatchPublishingRoute<Source, Def, DecodeCodec, Wiring, Extra, Size>,
    InjectRoute<Source, Def, DecodeCodec, Extra>,
    BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>,
);

// A plan changes how deliveries run, never where their retry copies go.
impl<Route: RetryDestinationsDeclared, Plan> RetryDestinationsDeclared for Dispatched<Route, Plan> {}

// A declaration rides the registration, so a step after it plans the registration it wraps.
impl<Route: OneTaskPlanned, Dead> OneTaskPlanned for DeclaredRoute<Route, Dead> {
    type Route = DeclaredRoute<Route::Route, Dead>;
    type Plan = Route::Plan;

    fn into_planned(self) -> (Self::Route, Self::Plan) {
        let (route, plan) = self.route.into_planned();
        (DeclaredRoute::new(route, self.declaration), plan)
    }
}

impl<Route, Plan> OneTaskPlanned for Dispatched<Route, Plan> {
    type Route = Route;
    type Plan = Plan;

    fn into_planned(self) -> (Route, Plan) {
        (self.route, self.plan)
    }
}

impl<B, Head, Routes, RouteCodec, RouteLayers, Pipe>
    Router<B, (Head, Routes), RouteCodec, RouteLayers, LocalPipeline<Pipe>>
where
    Head: OneTaskPlanned,
{
    /// Gives the registration just added (the preceding `include` call) the plan `change`
    /// makes of the one it has. A runner's own mount steps call it; the definition's `workers`
    /// value does not apply to a planned registration.
    #[doc(hidden)]
    #[allow(clippy::type_complexity)] // the router's own type, carried
    pub fn replan<Next>(
        self,
        change: impl FnOnce(Head::Plan) -> Next,
    ) -> Router<
        B,
        (Dispatched<Head::Route, Next>, Routes),
        RouteCodec,
        RouteLayers,
        LocalPipeline<Pipe>,
    > {
        let (route, plan) = self.routes.0.into_planned();
        Router {
            routes: (
                Dispatched {
                    route,
                    plan: change(plan),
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

/// A registration the fold opens into the parts a plan runs: the subscription, its handler and
/// what each delivery runs under. Every single-message registration of a local router is one;
/// its plain opening and its planned one ([`Dispatched`]) both go through it.
#[doc(hidden)]
pub trait OpenOneTaskRoute<B: Broker, State, Pipe> {
    /// The descriptor the registration subscribes through.
    type Source;
    /// What the registration declared about its retries: [`Undeclared`], or
    /// [`DeclaredOn`] the descriptor's copy path where the mount site declared a cap or a
    /// dead-letter destination.
    type Declaration;
    /// The opened subscription.
    type Sub: Subscriber;
    /// The handler each delivery runs.
    type Body: Handler<<Self::Sub as Subscriber>::Message, Self::Cx, State>;
    /// The broker's typed per-delivery context the handler reads.
    type Cx: BuildContext<<Self::Sub as Subscriber>::Message> + MaybeSendSync + 'static;

    /// The descriptor, read before the registration opens.
    fn source(&self) -> &Self::Source;

    /// Subscribes against `connected` and builds the handler; `declaration` is what the mount
    /// site declared about the registration's retries, taken into the descriptor first.
    ///
    /// # Errors
    ///
    /// The broker's refusal of the declaration, of the subscription, or to pair a publisher the
    /// handler holds.
    #[allow(clippy::type_complexity)] // the route's own parts, named once here
    fn open_route(
        self,
        connected: &Connected<B>,
        scope: &ScopeDelivery,
        declaration: RetryDeclaration,
        pipeline: &Pipe,
    ) -> impl Future<Output = Result<OneTaskRoute<Self::Sub, Self::Body, Self::Cx>, BoxError>>;
}

/// A registration that bound no deferred-retry position of its own: its plan's copies leave
/// through the broker's default publisher. Machinery; never named directly.
///
/// A trait with no parameters, so the opening of a registration that did bind one
/// (`fold_retry`) stays apart from this one.
#[doc(hidden)]
pub trait UnboundRetry {}

impl<S, H, Cx> UnboundRetry for SubscribeRoute<S, H, Cx> {}
impl<S, H, Cx, Size> UnboundRetry for BatchRoute<S, H, Cx, Size> {}
impl<Source, Def, DecodeCodec, Wiring, Extra> UnboundRetry
    for PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>
{
}
impl<Source, Def, DecodeCodec, Wiring, Extra> UnboundRetry
    for RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>
{
}
impl<Source, Def, DecodeCodec, Wiring, Extra, Size> UnboundRetry
    for BatchPublishingRoute<Source, Def, DecodeCodec, Wiring, Extra, Size>
{
}
impl<Source, Def, DecodeCodec, Extra> UnboundRetry
    for InjectRoute<Source, Def, DecodeCodec, Extra>
{
}
impl<Source, Def, DecodeCodec, Extra, Size> UnboundRetry
    for BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>
{
}
impl<Route: UnboundRetry, Dead> UnboundRetry for DeclaredRoute<Route, Dead> {}

/// Implements the plain opening of every [`OpenOneTaskRoute`] registration: no plan, the router's
/// layer stack beside the handler.
macro_rules! open_plain {
    ($([$($param:ident),+] $route:ty),+ $(,)?) => {$(
        impl<B, State, Pipe, $($param),+> OpenLayered<B, State, Pipe> for $route
        where
            B: Broker,
            State: MaybeSendSync + 'static,
            $route: OpenOneTaskRoute<B, State, Pipe>,
            <<$route as OpenOneTaskRoute<B, State, Pipe>>::Sub as Subscriber>::Message: 'static,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Body: 'static,
            NoCopies: AppliesDeclaration<<$route as OpenOneTaskRoute<B, State, Pipe>>::Declaration>,
            $route: AttemptsCounted<B, DefaultCopies>,
        {
            type Opened<Layers: BlanketLayer + Clone> = OpenedRoute<
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Sub,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Body,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                Layers,
            >;

            async fn open_layered<Layers: BlanketLayer + Clone>(
                self,
                connected: &Connected<B>,
                layers: &Layers,
                scope: &ScopeDelivery,
        pipeline: &Pipe,
            ) -> Result<Self::Opened<Layers>, BoxError> {
                let route = self.open_route(connected, scope, RetryDeclaration::new(), pipeline).await?;
                Ok(OpenedRoute::new(
                    route.subscriber,
                    route.handler,
                    layers.clone(),
                    route.name,
                    route.delivery,
                    route.policies,
                ))
            }
        }
    )+};
}

open_plain!(
    [S, H, Cx] SubscribeRoute<S, H, Cx>,
    [Source, Def, DecodeCodec, Wiring, Extra] PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    [Source, Def, DecodeCodec, Wiring, Extra] RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    [Source, Def, DecodeCodec, Extra] InjectRoute<Source, Def, DecodeCodec, Extra>,
    [S, H, Cx, Dead] DeclaredRoute<SubscribeRoute<S, H, Cx>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Dead]
        DeclaredRoute<PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Dead]
        DeclaredRoute<RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>, Dead>,
    [Source, Def, DecodeCodec, Extra, Dead]
        DeclaredRoute<InjectRoute<Source, Def, DecodeCodec, Extra>, Dead>,
);

// A declared registration opens as the one it wraps, with the declaration its mount chain made.
impl<B, State, Pipe, Route, Dead> OpenOneTaskRoute<B, State, Pipe> for DeclaredRoute<Route, Dead>
where
    B: Broker,
    Route: OpenOneTaskRoute<B, State, Pipe, Declaration = Undeclared>,
    Route::Source: SubscriptionSource<Connected<B>>,
{
    type Source = Route::Source;
    type Declaration = DeclaredOn<<Route::Source as SubscriptionSource<Connected<B>>>::Copies>;
    type Sub = Route::Sub;
    type Body = Route::Body;
    type Cx = Route::Cx;

    fn source(&self) -> &Self::Source {
        self.route.source()
    }

    fn open_route(
        self,
        connected: &Connected<B>,
        scope: &ScopeDelivery,
        _declaration: RetryDeclaration,
        pipeline: &Pipe,
    ) -> impl Future<Output = Result<OneTaskRoute<Self::Sub, Self::Body, Self::Cx>, BoxError>> {
        self.route
            .open_route(connected, scope, self.declaration, pipeline)
    }
}

impl<B, State, Pipe, Source, M, Input, DecodeCodec, Inner, Cx> OpenOneTaskRoute<B, State, Pipe>
    for SubscribeRoute<Source, Typed<M, Input, DecodeCodec, Inner>, Cx>
where
    B: Broker,
    Source: SubscriptionSource<Connected<B>>,
    Source::Subscriber: Subscriber<Message = M>,
    M: Settle,
    Input: Materialize<DecodeCodec, M>,
    Inner: Handler<Input::Target, Cx, State>,
    DecodeCodec: MaybeSendSync,
    State: MaybeSendSync,
    Cx: BuildContext<M> + MaybeSendSync + 'static,
{
    type Source = Source;
    type Declaration = Undeclared;
    type Sub = Source::Subscriber;
    type Body = Typed<M, Input, DecodeCodec, Inner>;
    type Cx = Cx;

    fn source(&self) -> &Source {
        &self.source
    }

    async fn open_route(
        self,
        connected: &Connected<B>,
        scope: &ScopeDelivery,
        declaration: RetryDeclaration,
        _pipeline: &Pipe,
    ) -> Result<OneTaskRoute<Self::Sub, Self::Body, Cx>, BoxError> {
        let (name, subscriber, delivery) =
            open_local_subscription::<B, _, _>(self.source, connected, scope, declaration).await?;
        Ok(OneTaskRoute {
            subscriber,
            handler: self.handler,
            name,
            delivery,
            policies: self.policies,
            input: <Input as InputKind>::input_label(),
        })
    }
}

/// Refuses a publish layer that needs headers where the kept copies, or the dead letter the
/// registration declared, leave without them.
///
/// # Errors
///
/// The destination of the copies or of the dead letter keeps no headers.
pub(super) fn require_kept_headers<Path: CopyPublisher>(
    subscription: &str,
    declaration: &RetryDeclaration,
    layers: Option<&'static str>,
    path: Option<&Path>,
) -> Result<(), BoxError> {
    let Some(path) = path else {
        return Ok(());
    };
    let ask = |destination: &str, publishes| {
        refused(
            layers,
            || path.keeps_headers(destination),
            subscription,
            Some(destination),
            publishes,
        )
        .map_err(|err| startup_failure("publish layer", subscription, err))
    };
    ask(path.address(), Publishes::RetryCopies)?;
    declaration
        .dead_letter()
        .map_or(Ok(()), |name| ask(name, Publishes::DeadLetters))
}

/// Refuses a registration that declared a cap or a dead letter which nothing counts, where its
/// copies wait in the mount's store. Asked once the subscription is open: a broker may learn the
/// envelope of a name by subscribing.
///
/// # Errors
///
/// Neither the broker nor a header on the copy counts the deliveries.
pub(super) fn require_kept_count<Copies: CopyPath, Path: CopyPublisher>(
    subscription: &str,
    declaration: &RetryDeclaration,
    uncounted: Option<&'static str>,
    path: Option<&Path>,
) -> Result<(), BoxError> {
    let Some(path) = path else {
        return Ok(());
    };
    let destination = path.address();
    require_count::<Copies>(
        subscription,
        declaration,
        uncounted,
        Some(destination),
        path.keeps_headers(destination),
    )
    .map_err(|err| startup_failure("retry count", subscription, err))
}

// One impl per route type, not one over every route: a retried route is opened by its own impl
// in `fold_retry`, and with a single impl that matches the compiler reports the bound that
// route fails (a transform that names the destination, a missing store) instead of "not a route
// this runner opens".
macro_rules! open_dispatched {
    ($([$($param:ident),+] $route:ty),+ $(,)?) => {$(
        impl<B, State, Pipe, Plan, $($param),+> OpenLayered<B, State, Pipe> for Dispatched<$route, Plan>
        where
            B: Broker,
            Pipe: PublishPipeline + Clone + 'static,
            State: MaybeSendSync + 'static,
            $route: OpenOneTaskRoute<B, State, Pipe>
                + UnboundRetry
                + AttemptsCounted<B, DefaultCopies>,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Source: SubscriptionSource<Connected<B>>,
            <<$route as OpenOneTaskRoute<B, State, Pipe>>::Sub as Subscriber>::Message: 'static,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Body: 'static,
            Plan: OneTaskDispatch<
                Copies: PairCopies<B, <$route as OpenOneTaskRoute<B, State, Pipe>>::Source, Pipe>
                    + AppliesDeclaration<<$route as OpenOneTaskRoute<B, State, Pipe>>::Declaration>,
            >,
            <Plan::Copies as PairCopies<B, <$route as OpenOneTaskRoute<B, State, Pipe>>::Source, Pipe>>::Path:
                PrepareCopy<<$route as OpenOneTaskRoute<B, State, Pipe>>::Cx>,
        {
            type Opened<Layers: BlanketLayer + Clone> = OpenedDispatch<
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Sub,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Body,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                Layers,
                Plan,
                <Plan::Copies as PairCopies<B, <$route as OpenOneTaskRoute<B, State, Pipe>>::Source, Pipe>>::Path,
            >;

            async fn open_layered<Layers: BlanketLayer + Clone>(
                self,
                connected: &Connected<B>,
                layers: &Layers,
                scope: &ScopeDelivery,
        pipeline: &Pipe,
            ) -> Result<Self::Opened<Layers>, BoxError> {
                let Self { route, plan } = self;
                // Paired before the subscription opens, so a copy path the broker refuses fails
                // the startup before any delivery arrives.
                let path = <Plan::Copies as PairCopies<
                    B,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Source,
                    Pipe,
                >>::pair(route.source(), connected, pipeline.clone())
                .await?;
                let uncounted = <$route as AttemptsCounted<B, DefaultCopies>>::uncounted(&route);
                let mut route = route
                    .open_route(connected, scope, RetryDeclaration::new(), pipeline)
                    .await?;
                route.delivery.answered(uncounted);
                require_kept_count::<
                    <<$route as OpenOneTaskRoute<B, State, Pipe>>::Source as SubscriptionSource<
                        Connected<B>,
                    >>::Copies,
                    _,
                >(&route.name, &route.delivery.declaration, uncounted, path.as_ref())?;
                require_kept_headers(
                    &route.name,
                    &route.delivery.declaration,
                    pipeline.counts_on_headers(),
                    path.as_ref(),
                )?;
                Ok(OpenedDispatch {
                    route,
                    layers: layers.clone(),
                    plan,
                    path,
                })
            }
        }
    )+};
}

open_dispatched!(
    [S, H, Cx] SubscribeRoute<S, H, Cx>,
    [Source, Def, DecodeCodec, Wiring, Extra] PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    [Source, Def, DecodeCodec, Wiring, Extra] RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    [Source, Def, DecodeCodec, Extra] InjectRoute<Source, Def, DecodeCodec, Extra>,
    [S, H, Cx, Dead] DeclaredRoute<SubscribeRoute<S, H, Cx>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Dead]
        DeclaredRoute<PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Dead]
        DeclaredRoute<RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>, Dead>,
    [Source, Def, DecodeCodec, Extra, Dead]
        DeclaredRoute<InjectRoute<Source, Def, DecodeCodec, Extra>, Dead>,
);

impl<State, Sub, Body, Cx, Layers, Plan, Path> RunRoutes<State>
    for OpenedDispatch<Sub, Body, Cx, Layers, Plan, Path>
where
    Sub: Subscriber,
    Sub::Message: 'static,
    State: MaybeSendSync + 'static,
    Body: Handler<Sub::Message, Cx, State> + 'static,
    Cx: BuildContext<Sub::Message> + MaybeSendSync + 'static,
    Layers: BlanketLayer,
    Plan: OneTaskDispatch,
    Path: PrepareCopy<Cx>,
{
    type Parks = Cell<bool>;

    fn run_parked<Signal, Host>(
        self,
        parks: &Cell<bool>,
        signal: Signal,
        state: StateRef<'_, State>,
        host: &Host,
    ) -> impl Future<Output = ()>
    where
        Signal: ShutdownWait + Halt + Clone,
        Host: Detach,
    {
        let Self {
            route,
            layers,
            plan,
            path,
        } = self;
        // The join's gate asks a probe of its own, taken before the plan's loop takes its.
        let probe = route.subscriber.ready_hint();
        let gate = signal.clone();
        Gated::new(parks, probe, gate, async move {
            // Applied where the loop starts, as on a plain route: the wrapped handler's type is
            // the layer's own.
            let handler = BlanketLayer::apply::<Sub::Message, Cx, State, _>(&layers, route.handler);
            let route = OneTaskRoute {
                subscriber: route.subscriber,
                handler,
                name: route.name,
                delivery: route.delivery,
                policies: route.policies,
                input: route.input,
            };
            plan.run(route, path, signal, state, host, parks).await;
        })
    }
}
