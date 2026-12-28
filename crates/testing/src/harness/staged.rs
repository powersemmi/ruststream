//! The host of the stand-ins on the tokio runner: the app taken apart, not yet started.

use ruststream_runtime::testing::TestError;
use ruststream_runtime::{BrokerLifecycle, RouterDef};
use ruststream_runtime_tokio::{App, Starter, TestParts};

use super::{DEFAULT_SETTLE_DEADLINE, TestApp, clock_is_paused};
use crate::stand_ins::{Mounts, Registry, StandIns};
use ruststream_core::SendBroker;

impl<State: Send + Sync + 'static> TestApp<State> {
    /// [`start`](Self::start) with [stand-ins](crate::StandIns): subscriptions the test mounts on
    /// the app's brokers to respond in place of other services. The app is the production one,
    /// unchanged: its layers do not wrap the stand-ins, and its `AsyncAPI` document does not name
    /// them.
    ///
    /// A stand-in opens before the app's own subscriptions, so it is there for the first message
    /// the app sends, an `after_startup` hook's included.
    ///
    /// # Errors
    ///
    /// [`TestError::StandInBroker`] if a stand-in names a broker type the app does not register
    /// exactly once, and [`TestError::StandInLabel`] if it names a label the app does not give to a
    /// broker of that type, both before anything of the app starts; otherwise as
    /// [`start`](Self::start).
    ///
    /// # Examples
    ///
    /// The service requests a quote, and the stand-in responds in place of the pricing service.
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
    /// tb.broker::<MemoryBroker>()
    ///     .subscriber("orders")
    ///     .assert_called_once()
    ///     .settled(HandlerOutcome::ack());
    /// tb.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub async fn with<A>(
        app: A,
        stand_ins: impl FnOnce(&mut StandIns<State>),
    ) -> Result<Self, TestError>
    where
        A: App<State = State>,
    {
        let (coordinator, parts) = Self::prepare(app);
        let (parts, _) = staged(parts, stand_ins)?;
        Self::in_process(coordinator, parts).await
    }

    /// [`with`](Self::with) against running brokers, as [`start_live`](Self::start_live) is to
    /// [`start`](Self::start): the same test body in both modes.
    ///
    /// Here a stand-in is a real subscription. On a broker where subscribers of one group share
    /// the messages, its descriptor names a group of its own. In one group the two share the
    /// messages: the harness waits for the subscription the broker's routing names, and a publish
    /// fails with [`TestError::NotSettled`] when the server gives the message to the other.
    ///
    /// [`settle`](Self::settle) waits for the record [`start_live`](Self::start_live) describes; a
    /// message an `after_startup` hook publishes is outside it. To read one, the test waits for a
    /// signal its stand-in sends when the message arrives, then settles.
    ///
    /// # Errors
    ///
    /// [`TestError::StandInBroker`] and [`TestError::StandInLabel`] as for [`with`](Self::with);
    /// otherwise as [`start_live`](Self::start_live).
    ///
    /// # Examples
    ///
    /// One body runs in process and against a running broker. The place of a name can be taken by
    /// a descriptor of the broker.
    ///
    /// ```no_run
    /// # #[cfg(all(feature = "tokio", feature = "json"))]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::memory::MemorySource;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::runtime::RequestError;
    /// use ruststream::testing::{StandIns, TestApp};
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
    /// fn app() -> impl App<State = ()> {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(price).out(Pricing, Request)
    ///     })
    /// }
    ///
    /// fn pricing_service(stand_ins: &mut StandIns<()>) {
    ///     stand_ins.broker::<MemoryBroker>().respond(
    ///         MemorySource::new("quotes.request"),
    ///         |request: &QuoteRequest| Quote { price: request.id * 10 },
    ///     );
    /// }
    ///
    /// async fn an_order_is_accepted(
    ///     tb: &TestApp<()>,
    /// ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    ///     tb.broker::<MemoryBroker>().message(&Order { id: 4 }).publish().await?;
    ///     tb.broker::<MemoryBroker>()
    ///         .subscriber("orders")
    ///         .assert_called_once()
    ///         .settled(HandlerOutcome::ack());
    ///     Ok(())
    /// }
    ///
    /// let in_process = TestApp::with(app(), pricing_service).await?;
    /// an_order_is_accepted(&in_process).await?;
    /// in_process.shutdown().await?;
    ///
    /// let live = TestApp::with_live(app(), pricing_service).await?;
    /// an_order_is_accepted(&live).await?;
    /// live.shutdown().await?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(all(feature = "tokio", feature = "json")))]
    /// # fn main() {}
    /// ```
    pub async fn with_live<A>(
        app: A,
        stand_ins: impl FnOnce(&mut StandIns<State>),
    ) -> Result<Self, TestError>
    where
        A: App<State = State>,
    {
        if clock_is_paused() {
            return Err(TestError::PausedClock);
        }
        let (coordinator, parts) = Self::prepare(app);
        let (parts, count) = staged(parts, stand_ins)?;
        Self::live(coordinator, parts, count, DEFAULT_SETTLE_DEADLINE).await
    }
}

/// Mounts what `stand_ins` asks for on the app taken apart, and counts the subscriptions that
/// came of it.
fn staged<State>(
    parts: TestParts<State>,
    stand_ins: impl FnOnce(&mut StandIns<State>),
) -> Result<(TestParts<State>, usize), TestError> {
    let mut collected = StandIns::new(Staged::new(parts));
    stand_ins(&mut collected);
    collected.finish().map(|staged| {
        // One starter for each subscription.
        let count = staged.ahead.len();
        (staged.into_parts(), count)
    })
}

/// An app's parts and the starters of its stand-ins, which run ahead of the app's own.
#[doc(hidden)]
#[allow(missing_debug_implementations)]
pub struct Staged<State> {
    pub(super) parts: TestParts<State>,
    pub(super) ahead: Vec<Starter<State>>,
}

impl<State> Staged<State> {
    pub(super) const fn new(parts: TestParts<State>) -> Self {
        Self {
            parts,
            ahead: Vec::new(),
        }
    }

    /// The parts with the starters of the stand-ins in front of the app's.
    pub(super) fn into_parts(self) -> TestParts<State> {
        let Self {
            mut parts,
            mut ahead,
        } = self;
        ahead.append(&mut parts.starters);
        parts.starters = ahead;
        parts
    }
}

impl<State> Registry for Staged<State>
where
    State: Send + Sync + 'static,
{
    fn brokers(&self) -> impl Iterator<Item = (Option<&str>, &dyn BrokerLifecycle)> {
        self.parts.brokers()
    }
}

impl<B, State, Routes> Mounts<B, State, Routes> for Staged<State>
where
    B: SendBroker + 'static,
    State: Send + Sync + 'static,
    Routes: RouterDef<B, State>,
{
    fn mount(&mut self, position: usize, routes: Routes) {
        self.parts
            .mount_stand_in::<B, Routes>(position, routes, &mut self.ahead);
    }
}
