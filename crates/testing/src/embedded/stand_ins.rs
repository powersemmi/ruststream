//! Stand-ins on the embedded runner: subscriptions a test mounts on the app's brokers to respond
//! in place of other services, opened on the broker's local router.

use std::marker::PhantomData;

use ruststream_core::{Broker, DefaultPublish, MaybeSendSync, PublishPolicy, Publisher};
use ruststream_runtime::testing::InProcess;
use ruststream_runtime::{
    AsDeclared, Axis, CloneSource, Declared, HandlerOutcome, Input, IntoDeclared, IntoSource,
    MountChain, OneByOne, OpenRoutes, PublishMount, PublishTransformIdentity,
    PublishTransformStack, ReplyLast, ReplyWiring, RouterMount, RouterWith, ToRequester,
    UnnamedCodec, WithSource, forms, subscriber,
};
use ruststream_runtime_embassy::{Scope, StandInList};

use crate::stand_in_bodies::{
    ByChain, ByDefinition, PlainDefinition, Receive, ReplyDefinition, Respond, StandInResponse,
};

/// The stand-ins of a test, being mounted on the app's brokers: the argument of the closure of
/// [`TestApp::with`](super::TestApp::with).
///
/// A stand-in is a subscriber of the test's own, on the other side of what the service requests
/// and publishes. It is a subscription like any other: `subscriber(..)`, `settled(..)`, `settle()`
/// and `advance(..)` see it. `shutdown` stops the stand-ins together with the app's own
/// subscriptions. Each stand-in takes one of the subscriptions the broker has room for, as each of
/// the app's does (the no-alloc local bus has a fixed number, `SUBSCRIPTIONS`), so a test gives the
/// bus room for both.
/// [`respond`](BrokerStandIns::respond) sends a response to a request,
/// [`receive`](BrokerStandIns::receive) settles a message, and
/// [`include`](BrokerStandIns::include) mounts an ordinary handler or a whole chain.
///
/// The closures of `respond` and `receive` are plain ones. They take an owned decoded message, read
/// by the default codec, which writes the response too. A handler that borrows from the payload
/// goes through `include`, and so does another codec:
/// `include(Scope::<B>::local().with_codec(codec).include(handler))`. A response type is one a
/// reply handler with `ToRequester` can return: `Serialize`, deriving `Outgoing` with no name of its
/// own. Without the framework's `alloc` feature an address longer than a sent name holds counts as
/// none.
///
/// # Examples
///
/// ```
/// # #[cfg(all(not(feature = "tokio"), feature = "json"))]
/// # mod demo {
/// use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
/// use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts};
/// use ruststream::testing::embedded::TestApp;
/// use ruststream::{Outgoing, subscriber};
/// use serde::{Deserialize, Serialize};
///
/// type Bus = LocalMemoryBroker<4>;
///
/// #[derive(Serialize, Deserialize, Outgoing)]
/// #[outgoing(name = "orders")]
/// struct Order {
///     id: u8,
/// }
///
/// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
/// #[outgoing(name = "orders.accepted")]
/// struct Accepted {
///     id: u8,
/// }
///
/// #[subscriber(LocalMemorySource::new("orders"), reply)]
/// async fn accept(order: &Order) -> Accepted {
///     Accepted { id: order.id }
/// }
///
/// fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(bus, |b| b.include(accept).out_reply(LocalMemoryPublish))
/// }
///
/// pub async fn an_order_is_announced() -> Result<(), Box<dyn std::error::Error>> {
///     let tb = TestApp::with(app(Bus::new()), |stand_ins| {
///         // The broker type the app registers, as in `tb.broker::<Bus>()`.
///         stand_ins
///             .broker::<Bus>()
///             .receive("orders.accepted", |_: &Accepted| HandlerOutcome::ack());
///     })
///     .await?;
///     tb.broker::<Bus>().message(&Order { id: 4 }).publish().await?;
///
///     tb.broker::<Bus>()
///         .subscriber("orders.accepted")
///         .assert_called_once()
///         .with(&Accepted { id: 4 });
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(all(not(feature = "tokio"), feature = "json"))]
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     embassy_futures::block_on(demo::an_order_is_announced())
/// # }
/// # #[cfg(not(all(not(feature = "tokio"), feature = "json")))]
/// # fn main() {}
/// ```
#[derive(Debug)]
pub struct StandIns<State> {
    list: StandInList<State>,
}

impl<State> StandIns<State> {
    pub(super) fn new() -> Self {
        Self {
            list: StandInList::default(),
        }
    }

    pub(super) fn into_list(self) -> StandInList<State> {
        self.list
    }

    /// The stand-ins on the app's broker of type `B`.
    ///
    /// Naming a broker the app does not register exactly once fails the start with
    /// [`TestError::StandInBroker`](ruststream_runtime::testing::TestError::StandInBroker),
    /// whatever is mounted on it.
    ///
    /// # Examples
    ///
    /// See [`StandIns`].
    pub fn broker<B>(&mut self) -> BrokerStandIns<'_, B, State>
    where
        B: InProcess + 'static,
    {
        self.list.name::<B>();
        BrokerStandIns {
            stand_ins: self,
            broker: PhantomData,
        }
    }
}

/// The stand-ins of one broker, from [`StandIns::broker`]. Each method mounts one and returns the
/// same value, so the calls chain.
#[derive(Debug)]
pub struct BrokerStandIns<'a, B, State> {
    stand_ins: &'a mut StandIns<State>,
    broker: PhantomData<fn() -> B>,
}

/// The chain of a stand-in that responds: the reply on the broker's own publisher, sent where the
/// request says.
type RespondChain<B, Def> = RouterWith<
    PublishMount,
    Scope<B>,
    Def,
    (
        WithSource<
            ReplyWiring<
                <<B as Broker>::Connected as DefaultPublish>::Policy,
                UnnamedCodec,
                PublishTransformStack<PublishTransformIdentity, ToRequester>,
            >,
        >,
        (),
    ),
    ReplyLast,
>;

// The mount has happened by the time a method returns: the value is only there to chain.
#[allow(clippy::return_self_not_must_use)]
impl<B, State> BrokerStandIns<'_, B, State>
where
    B: InProcess + 'static,
{
    /// Responds to what arrives at `source` with what `response` returns, sent to the address the
    /// message names. A message that names none is acknowledged, and nothing is published.
    ///
    /// # Examples
    ///
    /// See [`TestApp::with`](super::TestApp::with).
    pub fn respond<In, R, F, Source>(self, source: Source, response: F) -> Self
    where
        B::Connected: DefaultPublish<Policy: PublishPolicy<B::Connected, Live: Publisher>>,
        State: MaybeSendSync,
        Source: IntoSource<Source: CloneSource>,
        In: Input<Axis: Axis<Family = OneByOne>>,
        R: StandInResponse,
        F: Fn(&In) -> R + MaybeSendSync + 'static,
        RespondChain<B, ReplyDefinition<In, R, Respond<F>, Source>>:
            MountChain<Routes: OpenRoutes<B, State, Opened: 'static> + 'static>,
    {
        let definition: ReplyDefinition<In, R, Respond<F>, Source> =
            subscriber::<_, In, R, (), (), State, _>(source, Respond { response })
                .undocumented()
                .reply()
                // Never published to: `ToRequester` names the destination of every message that
                // has an address, and a message without one gets no response.
                .to("")
                .build();
        let chain =
            <forms::Publishing as RouterMount<Scope<B>, _>>::begin(definition, Scope::<B>::local())
                .out_reply(<<B::Connected as DefaultPublish>::Policy>::default())
                .transform(ToRequester);
        self.mounted(MountChain::finish(chain))
    }

    /// Takes what arrives at `source` and settles it as `settle` says.
    ///
    /// The delay of [`HandlerOutcome::retry_after`] applies to a stand-in mounted with
    /// [`include`](Self::include) and `.retry_capacity::<N>()`. A `receive` has no room for a held
    /// copy, so the message comes back at once.
    ///
    /// # Examples
    ///
    /// See [`StandIns`].
    pub fn receive<In, F, Source>(self, source: Source, settle: F) -> Self
    where
        State: MaybeSendSync,
        Source: IntoSource<Source: CloneSource>,
        In: Input<Axis: Axis<Family = OneByOne>>,
        F: Fn(&In) -> HandlerOutcome + MaybeSendSync + 'static,
        PlainDefinition<In, Receive<F>, Source>: StandInRoutes<
                B,
                State,
                ByDefinition<AsDeclared>,
                Routes: OpenRoutes<B, State, Opened: 'static>,
            >,
    {
        let definition: PlainDefinition<In, Receive<F>, Source> =
            subscriber::<_, In, (), (), (), State, _>(source, Receive { settle })
                .undocumented()
                .build();
        self.mounted(StandInRoutes::<B, State, ByDefinition<AsDeclared>>::into_routes(definition))
    }

    /// Mounts a handler or a finished chain, as `include` of the app's own registration does:
    /// a `#[subscriber]` handler, a definition built with `subscriber(..)`, or a chain such as
    /// `Scope::<B>::local().include(handler).out_reply(policy)`.
    ///
    /// # Examples
    ///
    /// A handler waits where a closure cannot, and a chain also binds what the handler publishes
    /// through.
    ///
    /// ```
    /// # #[cfg(all(not(feature = "tokio"), feature = "json"))]
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use embassy_time::Timer;
    /// use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
    /// use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Scope};
    /// use ruststream::testing::embedded::TestApp;
    /// use ruststream::{Outgoing, subscriber};
    /// use serde::{Deserialize, Serialize};
    ///
    /// type Bus = LocalMemoryBroker<4>;
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.accepted")]
    /// struct Accepted {
    ///     id: u8,
    /// }
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.shipped")]
    /// struct Shipped {
    ///     id: u8,
    /// }
    ///
    /// /// The warehouse takes a second to ship.
    /// #[subscriber(LocalMemorySource::new("orders.accepted"), reply)]
    /// async fn ship(order: &Accepted) -> Shipped {
    ///     Timer::after_secs(1).await;
    ///     Shipped { id: order.id }
    /// }
    ///
    /// #[subscriber(LocalMemorySource::new("orders.shipped"))]
    /// async fn bill(_order: &Shipped) -> HandlerOutcome {
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    ///     EmbeddedApp::new().with_broker(bus, |b| b)
    /// }
    ///
    /// pub async fn an_order_is_billed() -> Result<(), Box<dyn std::error::Error>> {
    ///     let tb = TestApp::with(app(Bus::new()), |stand_ins| {
    ///         stand_ins
    ///             .broker::<Bus>()
    ///             // A chain: the handler and the publisher of its reply.
    ///             .include(Scope::<Bus>::local().include(ship).out_reply(LocalMemoryPublish))
    ///             // A handler.
    ///             .include(bill);
    ///     })
    ///     .await?;
    ///     tb.broker::<Bus>().message(&Accepted { id: 4 }).publish().await?;
    ///     tb.advance(Duration::from_secs(1)).await?;
    ///
    ///     tb.broker::<Bus>().subscriber("orders.shipped").assert_called_once();
    ///     tb.shutdown().await?;
    ///     Ok(())
    /// }
    /// # }
    /// # #[cfg(all(not(feature = "tokio"), feature = "json"))]
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// #     embassy_futures::block_on(demo::an_order_is_billed())
    /// # }
    /// # #[cfg(not(all(not(feature = "tokio"), feature = "json")))]
    /// # fn main() {}
    /// ```
    pub fn include<D, Mk>(self, mounted: D) -> Self
    where
        D: StandInRoutes<B, State, Mk, Routes: OpenRoutes<B, State, Opened: 'static>>,
    {
        self.mounted(mounted.into_routes())
    }

    fn mounted<Routes>(self, routes: Routes) -> Self
    where
        Routes: OpenRoutes<B, State, Opened: 'static> + 'static,
    {
        self.stand_ins.list.push::<B, Routes>(routes);
        self
    }
}

/// What a stand-in mounts: a handler definition, or a finished chain of the broker's local router.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be mounted as a stand-in on broker `{B}`",
    note = "pass a `#[subscriber]` handler, a definition built with `subscriber(..)`, or a chain \
            of `Scope::<B>::local()`, for this broker and the app's state type",
    note = "a handler with `Out` slots is mounted as a chain that binds each one: \
            `Scope::<B>::local().include(handler).out(marker, policy)`"
)]
pub trait StandInRoutes<B: InProcess + 'static, State, Mk> {
    type Routes: OpenRoutes<B, State, Opened: 'static> + 'static;

    fn into_routes(self) -> Self::Routes;
}

impl<B, State, Chain> StandInRoutes<B, State, ByChain> for Chain
where
    B: InProcess + 'static,
    Chain: MountChain<Routes: OpenRoutes<B, State, Opened: 'static> + 'static>,
{
    type Routes = Chain::Routes;

    fn into_routes(self) -> Self::Routes {
        self.finish()
    }
}

impl<B, State, Def, Mk> StandInRoutes<B, State, ByDefinition<Mk>> for Def
where
    B: InProcess + 'static,
    Def: IntoDeclared<Mk>,
    <Def::Decl as Declared>::Form: RouterMount<
            Scope<B>,
            <Def::Decl as Declared>::Settings,
            Out: MountChain<Routes: OpenRoutes<B, State, Opened: 'static> + 'static>,
        >,
{
    type Routes = <<<Def::Decl as Declared>::Form as RouterMount<
        Scope<B>,
        <Def::Decl as Declared>::Settings,
    >>::Out as MountChain>::Routes;

    fn into_routes(self) -> Self::Routes {
        <<Def::Decl as Declared>::Form as RouterMount<Scope<B>, _>>::begin(
            self.into_declared().declare(),
            Scope::<B>::local(),
        )
        .finish()
    }
}
