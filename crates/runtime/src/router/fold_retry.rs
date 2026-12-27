//! The deferred-retry position of a registration the one-task fold opens: `.out_retry(policy)`
//! on a local chain, typed in the route, its copies kept in the store of the mount's plan and
//! published through the policy the mount site named.
//!
//! The multi-thread runner erases the position into a pairing it calls at startup and a publisher
//! it calls per copy. Here nothing is erased: the route carries the policy, and the plan's store
//! holds the publisher it pairs into, so a copy leaves with no dynamic call.

// Written over the contract traits for a runner that polls on one thread.
#![allow(clippy::future_not_send)]

use core::marker::PhantomData;

use crate::lifecycle::BoxError;
#[cfg(ruststream_alloc)]
use crate::metadata::OutgoingKind;
use crate::middleware::BlanketLayer;
use crate::publish::PublishPipeline;
use crate::redelivery::{
    AppliesDeclaration, CopiesThrough, LocalRetrySlot, NoCopies, PairSlot, PublishesCopiesHere,
    ScopeDelivery,
};
use crate::retry::{RetryOffer, RetryOpen, SettlesDestination};
use ruststream_core::MaybeSendSync;
use ruststream_core::NameText;

use crate::{
    Broker, Connected, CopyPath, DestinationDeclared, OutAttachment, Reads, Retry,
    RetryDeclaration, Subscriber, SubscriptionSource,
};

use super::builder::{AttachRetry, Router};
use super::fold::OpenLayered;
use super::fold_batch::{
    OneTaskBatchDispatch, OpenBatchRoute, OpenedBatchDispatch, SequentialBatchPlan,
};
use super::fold_plan::{
    BatchWidth, Dispatched, OneTaskDispatch, OneTaskPlanned, OpenOneTaskRoute, OpenedDispatch,
    SequentialPlan, require_kept_count, require_kept_headers,
};
use super::local::LocalPipeline;
use super::routes::{AttemptsCounted, BatchRoute, SubscribeRoute};
use super::routes::{DeclaredRoute, RetryDestinationsDeclared, RouteMetadata};
use super::routes_inject::{BatchInjectRoute, InjectRoute};
use super::routes_publish::{BatchPublishingRoute, PublishingRoute, RawReplyRoute};

/// The subscription descriptor of a registration on a local chain, read while the chain is still
/// being written, before any state type is known. Machinery; never named directly.
#[doc(hidden)]
pub trait OneTaskRouteSource {
    /// The descriptor the registration subscribes through.
    type Source;
}

/// Implements [`OneTaskRouteSource`] for the registrations a local mount site adds.
macro_rules! route_source {
    ($([$($param:ident),+] $route:ty => $source:ident),+ $(,)?) => {$(
        impl<$($param),+> OneTaskRouteSource for $route {
            type Source = $source;
        }
    )+};
}

route_source!(
    [S, H, Cx] SubscribeRoute<S, H, Cx> => S,
    [S, H, Cx, Size] BatchRoute<S, H, Cx, Size> => S,
    [Source, Def, DecodeCodec, Wiring, Extra, Size]
        BatchPublishingRoute<Source, Def, DecodeCodec, Wiring, Extra, Size> => Source,
    [Source, Def, DecodeCodec, Wiring, Extra]
        PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra> => Source,
    [Source, Def, DecodeCodec, Wiring, Extra]
        RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra> => Source,
    [Source, Def, DecodeCodec, Extra] InjectRoute<Source, Def, DecodeCodec, Extra> => Source,
    [Source, Def, DecodeCodec, Extra, Size]
        BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size> => Source,
);

impl<Route: OneTaskRouteSource, Dead> OneTaskRouteSource for DeclaredRoute<Route, Dead> {
    type Source = Route::Source;
}

/// What the descriptor of a local registration declares about its retry copies.
type LocalCopies<B, Head> = <<<Head as OneTaskRouteSource>::Source as SubscriptionSource<
    Connected<B>,
>>::Copies as CopyPath>::Path;

/// Whether the registration says where its copies go: the descriptor's address, or a `.to(name)`.
type LocalSettled<B, Head, Dest> =
    <<LocalCopies<B, Head> as RetryOffer<Dest>>::Offer as SettlesDestination<Reads>>::Settled;

/// One registration of a local chain with the deferred-retry position bound: the route, and the
/// policy, destination and transforms its kept copies leave through.
#[doc(hidden)]
#[derive(Debug)]
pub struct OneTaskRetriedRoute<Route, Policy, Stack, Settled> {
    route: Route,
    slot: LocalRetrySlot<Policy, Stack>,
    _settled: PhantomData<fn() -> Settled>,
}

// The position on a local chain: the slot's policy and transforms kept typed in the route. The
// copy carries the delivery's own bytes, so the codec the chain resolved encodes nothing and is
// dropped. The tokio arm reads the router's `PublishPipeline`, which a `LocalPipeline` is not, so
// the two arms are disjoint. The transforms are held to the copy where the registration opens,
// which knows the context they read, so a misfit is reported with its own diagnostic rather than
// as a step the chain lacks.
impl<B, Head, Tail, C, Layers, Pipe, Policy, Transforms, Enc, Dest>
    AttachRetry<OutAttachment<Retry, Policy, Transforms, Enc>, Dest>
    for Router<B, (Head, Tail), C, Layers, LocalPipeline<Pipe>>
where
    B: Broker,
    Head: RetryOpen + RouteMetadata + OneTaskRouteSource,
    Head::Source: SubscriptionSource<Connected<B>>,
    // Where the broker moves the delivery itself, this is the bound that refuses the position and
    // names the descriptor, as on the multi-thread runner.
    LocalCopies<B, Head>: PublishesCopiesHere<Head::Source> + RetryOffer<Dest>,
    <LocalCopies<B, Head> as RetryOffer<Dest>>::Offer: SettlesDestination<Reads>,
{
    type Out = Router<
        B,
        (
            OneTaskRetriedRoute<Head, Policy, Transforms, LocalSettled<B, Head, Dest>>,
            Tail,
        ),
        C,
        Layers,
        LocalPipeline<Pipe>,
    >;

    fn attach_retry(
        self,
        slot: OutAttachment<Retry, Policy, Transforms, Enc>,
        destination: Option<NameText>,
    ) -> Self::Out {
        let (policy, stack, _codec) = slot.into_parts();
        // Only the metadata of the heap build is edited.
        #[cfg(ruststream_alloc)]
        let (mut head, tail) = self.routes;
        #[cfg(not(ruststream_alloc))]
        let (head, tail) = self.routes;
        // A destination named here is a channel of the service, as on the multi-thread runner.
        #[cfg(ruststream_alloc)]
        if let Some(destination) = destination.clone() {
            head.metadata_mut()
                .declare_copy(destination, OutgoingKind::RetryCopy);
        }
        Router {
            routes: (
                OneTaskRetriedRoute {
                    route: head,
                    slot: LocalRetrySlot {
                        policy,
                        destination,
                        stack,
                    },
                    _settled: PhantomData,
                },
                tail,
            ),
            codec: self.codec,
            layers: self.layers,
            pipeline: self.pipeline,
            _broker: PhantomData,
        }
    }
}

// The position changes how the copies leave, not how many elements a batch holds.
impl<Route: BatchWidth, Policy, Stack, Settled> BatchWidth
    for OneTaskRetriedRoute<Route, Policy, Stack, Settled>
{
    type Size = Route::Size;
}

// The registration that bound the position said where its copies go.
impl<Route, Policy, Stack> RetryDestinationsDeclared
    for OneTaskRetriedRoute<Route, Policy, Stack, DestinationDeclared>
{
}

// A step after the position plans the registration it wraps.
impl<Route: OneTaskPlanned, Policy, Stack, Settled> OneTaskPlanned
    for OneTaskRetriedRoute<Route, Policy, Stack, Settled>
{
    type Route = OneTaskRetriedRoute<Route::Route, Policy, Stack, Settled>;
    type Plan = Route::Plan;

    fn into_planned(self) -> (Self::Route, Self::Plan) {
        let (route, plan) = self.route.into_planned();
        (
            OneTaskRetriedRoute {
                route,
                slot: self.slot,
                _settled: PhantomData,
            },
            plan,
        )
    }
}

// One impl per route type, not one over every route: a batch registration is opened by its own
// impls, and with a single impl that matches both the compiler cannot tell the two apart.
//
// Without a plan the copies have nowhere to wait: the registration opens under the plain plan,
// whose store is none, and the bound on its copies names the step to add.
macro_rules! open_retried {
    ($([$($param:ident),+] $route:ty),+ $(,)?) => {$(
        impl<B, State, Pipe, Policy, Stack, Settled, $($param),+> OpenLayered<B, State, Pipe>
            for OneTaskRetriedRoute<$route, Policy, Stack, Settled>
        where
            B: Broker,
            State: MaybeSendSync + 'static,
            Pipe: PublishPipeline + Clone + 'static,
            $route: OpenOneTaskRoute<B, State, Pipe>
                + AttemptsCounted<B, CopiesThrough<Policy>>,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Source: SubscriptionSource<Connected<B>>,
            <<$route as OpenOneTaskRoute<B, State, Pipe>>::Sub as Subscriber>::Message: 'static,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Body: 'static,
            NoCopies: PairSlot<
                    B,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Source,
                    Policy,
                    Stack,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                    Pipe,
                > + AppliesDeclaration<<$route as OpenOneTaskRoute<B, State, Pipe>>::Declaration>,
        {
            type Opened<Layers: BlanketLayer + Clone> = OpenedDispatch<
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Sub,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Body,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                Layers,
                SequentialPlan,
                <NoCopies as PairSlot<
                    B,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Source,
                    Policy,
                    Stack,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                    Pipe,
                >>::Path,
            >;

            fn open_layered<Layers: BlanketLayer + Clone>(
                self,
                connected: &Connected<B>,
                layers: &Layers,
                scope: &ScopeDelivery,
        pipeline: &Pipe,
            ) -> impl Future<Output = Result<Self::Opened<Layers>, BoxError>> {
                open_retried(self, SequentialPlan, connected, layers, scope, pipeline)
            }
        }

        impl<B, State, Pipe, Policy, Stack, Settled, Plan, $($param),+> OpenLayered<B, State, Pipe>
            for Dispatched<OneTaskRetriedRoute<$route, Policy, Stack, Settled>, Plan>
        where
            B: Broker,
            State: MaybeSendSync + 'static,
            Pipe: PublishPipeline + Clone + 'static,
            $route: OpenOneTaskRoute<B, State, Pipe>
                + AttemptsCounted<B, CopiesThrough<Policy>>,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Source: SubscriptionSource<Connected<B>>,
            <<$route as OpenOneTaskRoute<B, State, Pipe>>::Sub as Subscriber>::Message: 'static,
            <$route as OpenOneTaskRoute<B, State, Pipe>>::Body: 'static,
            Plan: OneTaskDispatch<
                Copies: PairSlot<
                        B,
                        <$route as OpenOneTaskRoute<B, State, Pipe>>::Source,
                        Policy,
                        Stack,
                        <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                        Pipe,
                    > + AppliesDeclaration<<$route as OpenOneTaskRoute<B, State, Pipe>>::Declaration>,
            >,
        {
            type Opened<Layers: BlanketLayer + Clone> = OpenedDispatch<
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Sub,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Body,
                <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                Layers,
                Plan,
                <Plan::Copies as PairSlot<
                    B,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Source,
                    Policy,
                    Stack,
                    <$route as OpenOneTaskRoute<B, State, Pipe>>::Cx,
                    Pipe,
                >>::Path,
            >;

            fn open_layered<Layers: BlanketLayer + Clone>(
                self,
                connected: &Connected<B>,
                layers: &Layers,
                scope: &ScopeDelivery,
        pipeline: &Pipe,
            ) -> impl Future<Output = Result<Self::Opened<Layers>, BoxError>> {
                open_retried(self.route, self.plan, connected, layers, scope, pipeline)
            }
        }
    )+};
}

open_retried!(
    [S, H, Cx] SubscribeRoute<S, H, Cx>,
    [Source, Def, DecodeCodec, Wiring, Extra]
        PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    [Source, Def, DecodeCodec, Wiring, Extra]
        RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>,
    [Source, Def, DecodeCodec, Extra] InjectRoute<Source, Def, DecodeCodec, Extra>,
    [S, H, Cx, Dead] DeclaredRoute<SubscribeRoute<S, H, Cx>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Dead]
        DeclaredRoute<PublishingRoute<Source, Def, DecodeCodec, Wiring, Extra>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Dead]
        DeclaredRoute<RawReplyRoute<Source, Def, DecodeCodec, Wiring, Extra>, Dead>,
    [Source, Def, DecodeCodec, Extra, Dead]
        DeclaredRoute<InjectRoute<Source, Def, DecodeCodec, Extra>, Dead>,
);

// The batch twin of the impls above.
macro_rules! open_batch_retried {
    ($([$($param:ident),+] $route:ty),+ $(,)?) => {$(
        impl<B, State, Pipe, Policy, Stack, Settled, $($param),+> OpenLayered<B, State, Pipe>
            for OneTaskRetriedRoute<$route, Policy, Stack, Settled>
        where
            B: Broker,
            State: MaybeSendSync + 'static,
            Pipe: PublishPipeline + Clone + 'static,
            $route: OpenBatchRoute<B, State, Pipe>
                + AttemptsCounted<B, CopiesThrough<Policy>>,
            <$route as OpenBatchRoute<B, State, Pipe>>::Source: SubscriptionSource<Connected<B>>,
            NoCopies: PairSlot<
                    B,
                    <$route as OpenBatchRoute<B, State, Pipe>>::Source,
                    Policy,
                    Stack,
                    <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                    Pipe,
                > + AppliesDeclaration<<$route as OpenBatchRoute<B, State, Pipe>>::Declaration>,
            <NoCopies as PairSlot<
                B,
                <$route as OpenBatchRoute<B, State, Pipe>>::Source,
                Policy,
                Stack,
                <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                Pipe,
            >>::Path: MaybeSendSync,
        {
            type Opened<Layers: BlanketLayer + Clone> = OpenedBatchDispatch<
                <$route as OpenBatchRoute<B, State, Pipe>>::Sub,
                <$route as OpenBatchRoute<B, State, Pipe>>::Body,
                <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                SequentialBatchPlan,
                <NoCopies as PairSlot<
                    B,
                    <$route as OpenBatchRoute<B, State, Pipe>>::Source,
                    Policy,
                    Stack,
                    <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                    Pipe,
                >>::Path,
            >;

            fn open_layered<Layers: BlanketLayer + Clone>(
                self,
                connected: &Connected<B>,
                _layers: &Layers,
                scope: &ScopeDelivery,
        pipeline: &Pipe,
            ) -> impl Future<Output = Result<Self::Opened<Layers>, BoxError>> {
                open_retried_batch(self, SequentialBatchPlan, connected, scope, pipeline)
            }
        }

        impl<B, State, Pipe, Policy, Stack, Settled, Plan, $($param),+> OpenLayered<B, State, Pipe>
            for Dispatched<OneTaskRetriedRoute<$route, Policy, Stack, Settled>, Plan>
        where
            B: Broker,
            State: MaybeSendSync + 'static,
            Pipe: PublishPipeline + Clone + 'static,
            $route: OpenBatchRoute<B, State, Pipe>
                + AttemptsCounted<B, CopiesThrough<Policy>>,
            <$route as OpenBatchRoute<B, State, Pipe>>::Source: SubscriptionSource<Connected<B>>,
            Plan: OneTaskBatchDispatch<
                Copies: PairSlot<
                        B,
                        <$route as OpenBatchRoute<B, State, Pipe>>::Source,
                        Policy,
                        Stack,
                        <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                        Pipe,
                    > + AppliesDeclaration<<$route as OpenBatchRoute<B, State, Pipe>>::Declaration>,
            >,
            <Plan::Copies as PairSlot<
                B,
                <$route as OpenBatchRoute<B, State, Pipe>>::Source,
                Policy,
                Stack,
                <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                Pipe,
            >>::Path: MaybeSendSync,
        {
            type Opened<Layers: BlanketLayer + Clone> = OpenedBatchDispatch<
                <$route as OpenBatchRoute<B, State, Pipe>>::Sub,
                <$route as OpenBatchRoute<B, State, Pipe>>::Body,
                <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                Plan,
                <Plan::Copies as PairSlot<
                    B,
                    <$route as OpenBatchRoute<B, State, Pipe>>::Source,
                    Policy,
                    Stack,
                    <$route as OpenBatchRoute<B, State, Pipe>>::Cx,
                    Pipe,
                >>::Path,
            >;

            fn open_layered<Layers: BlanketLayer + Clone>(
                self,
                connected: &Connected<B>,
                _layers: &Layers,
                scope: &ScopeDelivery,
        pipeline: &Pipe,
            ) -> impl Future<Output = Result<Self::Opened<Layers>, BoxError>> {
                open_retried_batch(self.route, self.plan, connected, scope, pipeline)
            }
        }
    )+};
}

open_batch_retried!(
    [Source, Handler, Cx, Size] BatchRoute<Source, Handler, Cx, Size>,
    [Source, Handler, Cx, Size, Dead] DeclaredRoute<BatchRoute<Source, Handler, Cx, Size>, Dead>,
    [Source, Def, DecodeCodec, Wiring, Extra, Size]
        BatchPublishingRoute<Source, Def, DecodeCodec, Wiring, Extra, Size>,
    [Source, Def, DecodeCodec, Wiring, Extra, Size, Dead]
        DeclaredRoute<BatchPublishingRoute<Source, Def, DecodeCodec, Wiring, Extra, Size>, Dead>,
    [Source, Def, DecodeCodec, Extra, Size]
        BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>,
    [Source, Def, DecodeCodec, Extra, Size, Dead]
        DeclaredRoute<BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>, Dead>,
);

/// Opens a registration that bound the position under `plan`: the copy path paired from the
/// mount site's policy, then the subscription.
///
/// # Errors
///
/// The broker's refusal to pair the policy, to say the address, or to subscribe, and a cap or a
/// dead letter that nothing counts.
#[allow(clippy::type_complexity)] // the opened parts, named once here
async fn open_retried<B, State, Pipe, Route, Policy, Stack, Settled, Plan, Layers>(
    retried: OneTaskRetriedRoute<Route, Policy, Stack, Settled>,
    plan: Plan,
    connected: &Connected<B>,
    layers: &Layers,
    scope: &ScopeDelivery,
    pipeline: &Pipe,
) -> Result<
    OpenedDispatch<
        Route::Sub,
        Route::Body,
        Route::Cx,
        Layers,
        Plan,
        <Plan::Copies as PairSlot<B, Route::Source, Policy, Stack, Route::Cx, Pipe>>::Path,
    >,
    BoxError,
>
where
    B: Broker,
    State: MaybeSendSync + 'static,
    Pipe: PublishPipeline + Clone + 'static,
    Route: OpenOneTaskRoute<B, State, Pipe> + AttemptsCounted<B, CopiesThrough<Policy>>,
    Route::Source: SubscriptionSource<Connected<B>>,
    <Route::Sub as Subscriber>::Message: 'static,
    Route::Body: 'static,
    Plan: OneTaskDispatch<Copies: PairSlot<B, Route::Source, Policy, Stack, Route::Cx, Pipe>>,
    Layers: BlanketLayer + Clone,
{
    let OneTaskRetriedRoute { route, slot, .. } = retried;
    // Paired before the subscription opens, so a policy the broker refuses fails the startup
    // before any delivery arrives.
    let path =
        <Plan::Copies as PairSlot<B, Route::Source, Policy, Stack, Route::Cx, Pipe>>::pair_slot(
            slot,
            route.source(),
            connected,
            pipeline.clone(),
        )
        .await?;
    let uncounted = <Route as AttemptsCounted<B, CopiesThrough<Policy>>>::uncounted(&route);
    let mut route = route
        .open_route(connected, scope, RetryDeclaration::new(), pipeline)
        .await?;
    route.delivery.answered(uncounted);
    require_kept_count::<<Route::Source as SubscriptionSource<Connected<B>>>::Copies, _>(
        &route.name,
        &route.delivery.declaration,
        uncounted,
        path.as_ref(),
    )?;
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

/// Opens a batch registration that bound the position under `plan`: the copy path paired from
/// the mount site's policy, then the subscription.
///
/// # Errors
///
/// The broker's refusal to pair the policy, to say the address, or to subscribe, and a cap or a
/// dead letter that nothing counts.
#[allow(clippy::type_complexity)] // the opened parts, named once here
async fn open_retried_batch<B, State, Pipe, Route, Policy, Stack, Settled, Plan>(
    retried: OneTaskRetriedRoute<Route, Policy, Stack, Settled>,
    plan: Plan,
    connected: &Connected<B>,
    scope: &ScopeDelivery,
    pipeline: &Pipe,
) -> Result<
    OpenedBatchDispatch<
        Route::Sub,
        Route::Body,
        Route::Cx,
        Plan,
        <Plan::Copies as PairSlot<B, Route::Source, Policy, Stack, Route::Cx, Pipe>>::Path,
    >,
    BoxError,
>
where
    B: Broker,
    State: MaybeSendSync + 'static,
    Pipe: PublishPipeline + Clone + 'static,
    Route: OpenBatchRoute<B, State, Pipe> + AttemptsCounted<B, CopiesThrough<Policy>>,
    Route::Source: SubscriptionSource<Connected<B>>,
    Plan: OneTaskBatchDispatch<Copies: PairSlot<B, Route::Source, Policy, Stack, Route::Cx, Pipe>>,
{
    let OneTaskRetriedRoute { route, slot, .. } = retried;
    // Paired before the subscription opens, so a policy the broker refuses fails the startup
    // before any delivery arrives.
    let path =
        <Plan::Copies as PairSlot<B, Route::Source, Policy, Stack, Route::Cx, Pipe>>::pair_slot(
            slot,
            route.source(),
            connected,
            pipeline.clone(),
        )
        .await?;
    let uncounted = <Route as AttemptsCounted<B, CopiesThrough<Policy>>>::uncounted(&route);
    let mut route = route
        .open_route(connected, scope, RetryDeclaration::new(), pipeline)
        .await?;
    route.delivery.answered(uncounted);
    require_kept_count::<<Route::Source as SubscriptionSource<Connected<B>>>::Copies, _>(
        &route.name,
        &route.delivery.declaration,
        uncounted,
        path.as_ref(),
    )?;
    require_kept_headers(
        &route.name,
        &route.delivery.declaration,
        pipeline.counts_on_headers(),
        path.as_ref(),
    )?;
    Ok(OpenedBatchDispatch { route, plan, path })
}
