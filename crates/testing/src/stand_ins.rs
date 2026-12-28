//! Stand-ins: subscriptions a test mounts on the app's brokers to respond in place of other
//! services. The host the mounts go to is a type parameter, so a runner brings its own.

use std::any::{TypeId, type_name};
use std::marker::PhantomData;

use ruststream_core::{Broker, DefaultPublish, PublishPolicy, Publisher};
use ruststream_runtime::testing::TestError;
use ruststream_runtime::{
    AsDeclared, Axis, BrokerLifecycle, CloneSource, Declared, HandlerOutcome, Input, IntoDeclared,
    IntoSource, MountChain, OneByOne, PublishMount, PublishTransformIdentity,
    PublishTransformStack, ReplyLast, ReplyWiring, Router, RouterDef, RouterMount, RouterWith,
    ToRequester, UnnamedCodec, WithSource, forms, subscriber,
};

use crate::stand_in_bodies::{
    ByChain, ByDefinition, PlainDefinition, Receive, ReplyDefinition, Respond, StandInResponse,
};

// The host a stand-in mounts on where the runner is not named: tokio's, and compio's in a build
// without tokio.
#[cfg(not(feature = "tokio"))]
use crate::compio::Staged as DefaultHost;
#[cfg(feature = "tokio")]
use crate::harness::Staged as DefaultHost;

/// The app's brokers in the order they are registered, each with its label.
#[doc(hidden)]
pub trait Registry {
    fn brokers(&self) -> impl Iterator<Item = (Option<&str>, &dyn BrokerLifecycle)>;
}

/// Mounts routes on the app's broker of type `B` at `position` of [`Registry::brokers`].
#[doc(hidden)]
pub trait Mounts<B, State, Routes> {
    fn mount(&mut self, position: usize, routes: Routes);
}

/// The position of the app's one broker of type `B`.
fn only<B: 'static>(host: &impl Registry) -> Result<usize, TestError> {
    let mut found = host
        .brokers()
        .enumerate()
        .filter(|(_, (_, broker))| broker.broker_type() == TypeId::of::<B>());
    let count = match (found.next(), found.next()) {
        (Some((position, _)), None) => return Ok(position),
        (None, _) => 0,
        (Some(_), Some(_)) => 2 + found.count(),
    };
    Err(TestError::StandInBroker {
        broker: type_name::<B>().to_owned(),
        count,
    })
}

/// The position of the app's broker of type `B` registered under `label`.
fn labeled<B: 'static>(host: &impl Registry, label: &str) -> Result<usize, TestError> {
    let found = host
        .brokers()
        .enumerate()
        .find(|(_, (name, _))| *name == Some(label));
    match found {
        Some((position, (_, broker))) if broker.broker_type() == TypeId::of::<B>() => Ok(position),
        other => Err(TestError::StandInLabel {
            label: label.to_owned(),
            broker: type_name::<B>().to_owned(),
            found: other.map(|(_, (_, broker))| broker.broker_name().to_owned()),
        }),
    }
}

/// The stand-ins of a test, being mounted on the app's brokers: the argument of the closure of
/// `TestApp::with`, of the tokio or compio harness.
///
/// A stand-in is a subscriber of the test's own, on the other side of what the service requests
/// and publishes. It is a subscription like any other: `subscriber(..)`, `settled(..)`, `settle()`
/// and `advance(..)` see it. `shutdown` stops the stand-ins together with the app's own
/// subscriptions.
/// [`respond`](BrokerStandIns::respond) sends a response to a request,
/// [`receive`](BrokerStandIns::receive) settles a message, and
/// [`include`](BrokerStandIns::include) mounts an ordinary handler or a whole chain.
///
/// The closures of `respond` and `receive` are plain ones. They take an owned decoded message, an
/// `InMessages` set included, read by the default codec, which writes the response too. A handler
/// that borrows from the payload goes through `include`, and so does another codec:
/// `include(Router::<B>::new().with_codec(codec).include(handler))`. A response type is one a reply
/// handler with `ToRequester` can return: `Serialize`, deriving `Outgoing` with no name of its own.
///
/// # Examples
///
/// ```
/// # #[cfg(all(feature = "tokio", feature = "json"))]
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
/// use ruststream::memory::MemoryBroker;
/// use ruststream::memory::prelude::*;
/// use ruststream::testing::TestApp;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize, Outgoing)]
/// #[outgoing(name = "orders")]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
/// #[outgoing(name = "orders.accepted")]
/// struct Accepted {
///     id: u64,
/// }
///
/// #[subscriber("orders", reply)]
/// async fn accept(order: &Order) -> Accepted {
///     Accepted { id: order.id }
/// }
///
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(accept).out_reply(Publish)
///     })
/// }
///
/// let tb = TestApp::with(app(), |stand_ins| {
///     stand_ins
///         .broker::<MemoryBroker>()
///         .receive("orders.accepted", |_: &Accepted| HandlerOutcome::ack());
/// })
/// .await?;
/// tb.broker::<MemoryBroker>().message(&Order { id: 4 }).publish().await?;
///
/// tb.broker::<MemoryBroker>()
///     .subscriber("orders.accepted")
///     .assert_called_once()
///     .with(&Accepted { id: 4 });
/// tb.shutdown().await?;
/// # Ok(())
/// # }
/// # #[cfg(not(all(feature = "tokio", feature = "json")))]
/// # fn main() {}
/// ```
#[derive(Debug)]
pub struct StandIns<State, Host = DefaultHost<State>> {
    host: Host,
    failed: Option<TestError>,
    state: PhantomData<fn() -> State>,
}

impl<State, Host> StandIns<State, Host> {
    /// Stand-ins that mount on `host`.
    pub(crate) const fn new(host: Host) -> Self {
        Self {
            host,
            failed: None,
            state: PhantomData,
        }
    }

    /// The host with every mount in it, or the first refusal.
    pub(crate) fn finish(self) -> Result<Host, TestError> {
        match self.failed {
            Some(refused) => Err(refused),
            None => Ok(self.host),
        }
    }

    /// The stand-ins on the app's broker of type `B`.
    ///
    /// Naming a broker the app does not register exactly once fails the start with
    /// [`TestError::StandInBroker`], whatever is mounted on it. Where the app has several brokers
    /// of one type under labels, [`broker_named`](Self::broker_named) picks one of them.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(all(feature = "tokio", feature = "json"))]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::testing::TestApp;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders")]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.accepted")]
    /// struct Accepted {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders", reply)]
    /// async fn accept(order: &Order) -> Accepted {
    ///     Accepted { id: order.id }
    /// }
    ///
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(accept).out_reply(Publish)
    ///     })
    /// }
    ///
    /// let tb = TestApp::with(app(), |stand_ins| {
    ///     // The broker type the app registers, as in `tb.broker::<MemoryBroker>()`.
    ///     stand_ins
    ///         .broker::<MemoryBroker>()
    ///         .receive("orders.accepted", |_: &Accepted| HandlerOutcome::ack());
    /// })
    /// .await?;
    /// tb.broker::<MemoryBroker>().message(&Order { id: 4 }).publish().await?;
    ///
    /// tb.broker::<MemoryBroker>().subscriber("orders.accepted").assert_called_once();
    /// tb.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub fn broker<B>(&mut self) -> BrokerStandIns<'_, B, State, Host>
    where
        B: Broker + 'static,
        Host: Registry,
    {
        let found = only::<B>(&self.host);
        self.on(found)
    }

    /// The stand-ins on the app's broker of type `B` registered under `label`, the label
    /// `with_broker_labeled` gave the broker. The test app addresses the same broker with
    /// `TestApp::broker_named`.
    ///
    /// A label the app does not give, or one it gives a broker of another type, fails the start
    /// with [`TestError::StandInLabel`], whatever is mounted on it.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(all(feature = "tokio", feature = "json"))]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::testing::TestApp;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders")]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.accepted")]
    /// struct Accepted {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders", reply)]
    /// async fn accept(order: &Order) -> Accepted {
    ///     Accepted { id: order.id }
    /// }
    ///
    /// /// Two brokers of one type, one for each region.
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0"))
    ///         .with_broker_labeled("eu", MemoryBroker::new(), |b| {
    ///             b.include(accept).out_reply(Publish)
    ///         })
    ///         .with_broker_labeled("us", MemoryBroker::new(), |b| {
    ///             b.include(accept).out_reply(Publish)
    ///         })
    /// }
    ///
    /// let tb = TestApp::with(app(), |stand_ins| {
    ///     stand_ins
    ///         .broker_named::<MemoryBroker>("eu")
    ///         .receive("orders.accepted", |_: &Accepted| HandlerOutcome::ack());
    /// })
    /// .await?;
    /// tb.broker_named("eu").message(&Order { id: 4 }).publish().await?;
    ///
    /// tb.broker_named("eu")
    ///     .subscriber("orders.accepted")
    ///     .assert_called_once()
    ///     .with(&Accepted { id: 4 });
    /// tb.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub fn broker_named<B>(&mut self, label: &str) -> BrokerStandIns<'_, B, State, Host>
    where
        B: Broker + 'static,
        Host: Registry,
    {
        let found = labeled::<B>(&self.host, label);
        self.on(found)
    }

    /// The stand-ins of the broker a lookup found, or of none with its refusal recorded. The first
    /// refusal is the one reported.
    fn on<B>(&mut self, found: Result<usize, TestError>) -> BrokerStandIns<'_, B, State, Host> {
        let position = found
            .map_err(|refused| {
                self.failed.get_or_insert(refused);
            })
            .ok();
        BrokerStandIns {
            stand_ins: self,
            position,
            broker: PhantomData,
        }
    }
}

/// The stand-ins of one broker, from [`StandIns::broker`] or [`StandIns::broker_named`]. Each
/// method mounts one and returns the same value, so the calls chain.
#[derive(Debug)]
pub struct BrokerStandIns<'a, B, State, Host = DefaultHost<State>> {
    stand_ins: &'a mut StandIns<State, Host>,
    /// Where the broker is among the app's, or `None` after a refusal.
    position: Option<usize>,
    broker: PhantomData<fn() -> B>,
}

// The mount has happened by the time a method returns: the value is only there to chain.
#[allow(clippy::return_self_not_must_use)]
impl<B, State, Host> BrokerStandIns<'_, B, State, Host>
where
    B: Broker + 'static,
{
    /// Responds to what arrives at `source` with what `response` returns, sent to the address the
    /// message names. A message that names none is acknowledged, and nothing is published.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(all(feature = "tokio", feature = "json"))]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::runtime::RequestError;
    /// use ruststream::testing::TestApp;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders")]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// struct Quote {
    ///     price: u64,
    /// }
    ///
    /// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "quotes.request", response = Quote)]
    /// struct QuoteRequest {
    ///     id: u64,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(QuoteRequest)]
    /// struct Pricing;
    ///
    /// /// Accepts an order once another service has quoted it.
    /// #[subscriber("orders")]
    /// async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    ///     pricing
    ///         .message(&QuoteRequest { id: order.id })
    ///         .request()
    ///         .response()
    ///         .await
    ///         .map_or_else(
    ///             |_: RequestError<_>| HandlerOutcome::retry(),
    ///             |_: Quote| HandlerOutcome::ack(),
    ///         )
    /// }
    ///
    /// /// The app `main` runs.
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(price).out(Pricing, Request)
    ///     })
    /// }
    ///
    /// let tb = TestApp::with(app(), |stand_ins| {
    ///     stand_ins
    ///         .broker::<MemoryBroker>()
    ///         .respond("quotes.request", |request: &QuoteRequest| Quote { price: request.id * 10 });
    /// })
    /// .await?;
    /// tb.broker::<MemoryBroker>().message(&Order { id: 4 }).publish().await?;
    ///
    /// tb.broker::<MemoryBroker>()
    ///     .subscriber("quotes.request")
    ///     .assert_called_once()
    ///     .with(&QuoteRequest { id: 4 });
    /// tb.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub fn respond<In, R, F, Source>(self, source: Source, response: F) -> Self
    where
        B::Connected: DefaultPublish<Policy: PublishPolicy<B::Connected, Live: Publisher>>,
        State: Send + Sync,
        Source: IntoSource<Source: CloneSource>,
        In: Input<Axis: Axis<Family = OneByOne>>,
        R: StandInResponse,
        F: Fn(&In) -> R + Send + Sync + 'static,
        RespondChain<B, ReplyDefinition<In, R, Respond<F>, Source>>:
            MountChain<Routes: RouterDef<B, State>>,
        Host: Mounts<
                B,
                State,
                <RespondChain<B, ReplyDefinition<In, R, Respond<F>, Source>> as MountChain>::Routes,
            >,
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
            <forms::Publishing as RouterMount<Router<B>, _>>::begin(definition, Router::<B>::new())
                .out_reply(<<B::Connected as DefaultPublish>::Policy>::default())
                .transform(ToRequester);
        self.mounted(MountChain::finish(chain))
    }

    /// Takes what arrives at `source` and settles it as `settle` says.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(all(feature = "tokio", feature = "json"))]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::testing::TestApp;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders")]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.accepted")]
    /// struct Accepted {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders", reply)]
    /// async fn accept(order: &Order) -> Accepted {
    ///     Accepted { id: order.id }
    /// }
    ///
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(accept).out_reply(Publish)
    ///     })
    /// }
    ///
    /// let tb = TestApp::with(app(), |stand_ins| {
    ///     stand_ins
    ///         .broker::<MemoryBroker>()
    ///         .receive("orders.accepted", |_: &Accepted| HandlerOutcome::ack());
    /// })
    /// .await?;
    /// tb.broker::<MemoryBroker>().message(&Order { id: 4 }).publish().await?;
    ///
    /// tb.broker::<MemoryBroker>()
    ///     .subscriber("orders.accepted")
    ///     .assert_called_once()
    ///     .with(&Accepted { id: 4 })
    ///     .settled(HandlerOutcome::ack());
    /// tb.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub fn receive<In, F, Source>(self, source: Source, settle: F) -> Self
    where
        State: Send + Sync,
        Source: IntoSource<Source: CloneSource>,
        In: Input<Axis: Axis<Family = OneByOne>>,
        F: Fn(&In) -> HandlerOutcome + Send + Sync + 'static,
        PlainDefinition<In, Receive<F>, Source>: StandInRoutes<B, State, ByDefinition<AsDeclared>>,
        Host: Mounts<
                B,
                State,
                <PlainDefinition<In, Receive<F>, Source> as StandInRoutes<
                    B,
                    State,
                    ByDefinition<AsDeclared>,
                >>::Routes,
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
    /// `Router::<B>::new().include(handler).out_reply(policy)`.
    ///
    /// # Examples
    ///
    /// A handler waits where a closure cannot, and a chain also binds what the handler publishes
    /// through.
    ///
    /// ```
    /// # #[cfg(all(feature = "tokio", feature = "json"))]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::runtime::Router;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::testing::TestApp;
    /// use serde::{Deserialize, Serialize};
    /// use std::time::Duration;
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders")]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.accepted")]
    /// struct Accepted {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders", reply)]
    /// async fn accept(order: &Order) -> Accepted {
    ///     Accepted { id: order.id }
    /// }
    ///
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(accept).out_reply(Publish)
    ///     })
    /// }
    ///
    /// #[derive(Serialize, Deserialize, Outgoing)]
    /// #[outgoing(name = "orders.shipped")]
    /// struct Shipped {
    ///     id: u64,
    /// }
    ///
    /// /// The warehouse takes a second to ship.
    /// #[subscriber("orders.accepted", reply)]
    /// async fn ship(order: &Order) -> Shipped {
    ///     tokio::time::sleep(Duration::from_secs(1)).await;
    ///     Shipped { id: order.id }
    /// }
    ///
    /// #[subscriber("orders.shipped")]
    /// async fn bill(_order: &Order) -> HandlerOutcome {
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// tokio::time::pause();
    /// let tb = TestApp::with(app(), |stand_ins| {
    ///     stand_ins
    ///         .broker::<MemoryBroker>()
    ///         // A chain: the handler and the publisher of its reply.
    ///         .include(Router::<MemoryBroker>::new().include(ship).out_reply(Publish))
    ///         // A handler.
    ///         .include(bill);
    /// })
    /// .await?;
    /// // The clock is paused, so the second of shipping passes at once.
    /// tb.broker::<MemoryBroker>().message(&Order { id: 4 }).publish().await?;
    ///
    /// tb.broker::<MemoryBroker>().subscriber("orders.shipped").assert_called_once();
    /// tb.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub fn include<D, Mk>(self, mounted: D) -> Self
    where
        D: StandInRoutes<B, State, Mk>,
        Host: Mounts<B, State, D::Routes>,
    {
        self.mounted(mounted.into_routes())
    }

    /// Mounts `routes`, unless a refusal is already recorded.
    fn mounted<Routes>(self, routes: Routes) -> Self
    where
        Routes: RouterDef<B, State>,
        Host: Mounts<B, State, Routes>,
    {
        if self.stand_ins.failed.is_none()
            && let Some(position) = self.position
        {
            self.stand_ins.host.mount(position, routes);
        }
        self
    }
}

/// The chain of a stand-in that responds: the reply on the broker's own publisher, sent where the
/// request says.
type RespondChain<B, Def> = RouterWith<
    PublishMount,
    Router<B>,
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

/// What a stand-in mounts: a handler definition, or a finished chain of the broker's router.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be mounted as a stand-in on broker `{B}`",
    note = "pass a `#[subscriber]` handler, a definition built with `subscriber(..)`, or a chain \
            of `Router::<B>::new()`, for this broker and the app's state type",
    note = "a handler with `Out` slots is mounted as a chain that binds each one: \
            `Router::<B>::new().include(handler).out(marker, policy)`"
)]
pub trait StandInRoutes<B: Broker + 'static, State, Mk> {
    type Routes: RouterDef<B, State>;

    fn into_routes(self) -> Self::Routes;
}

impl<B, State, Chain> StandInRoutes<B, State, ByChain> for Chain
where
    B: Broker + 'static,
    Chain: MountChain<Routes: RouterDef<B, State>>,
{
    type Routes = Chain::Routes;

    fn into_routes(self) -> Self::Routes {
        self.finish()
    }
}

impl<B, State, Def, Mk> StandInRoutes<B, State, ByDefinition<Mk>> for Def
where
    B: Broker + 'static,
    Def: IntoDeclared<Mk>,
    <Def::Decl as Declared>::Form: RouterMount<
            Router<B>,
            <Def::Decl as Declared>::Settings,
            Out: MountChain<Routes: RouterDef<B, State>>,
        >,
{
    type Routes = <<<Def::Decl as Declared>::Form as RouterMount<
        Router<B>,
        <Def::Decl as Declared>::Settings,
    >>::Out as MountChain>::Routes;

    fn into_routes(self) -> Self::Routes {
        <<Def::Decl as Declared>::Form as RouterMount<Router<B>, _>>::begin(
            self.into_declared().declare(),
            Router::<B>::new(),
        )
        .finish()
    }
}
