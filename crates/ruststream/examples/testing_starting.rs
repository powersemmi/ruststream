//! Starting and stopping the service under test: in process, against a running stand, with
//! dependencies the test hands in, and the teardown that reports how the run ended. Every scenario
//! is a test of its own, the way a service writes it.
//!
//! ```text
//! cargo test --example testing_starting --features testing,macros,memory,json
//! ```

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
// A plain build compiles the services; the tests that use them exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

mod start {
    use std::convert::Infallible;
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::Order;

    /// What the service loads before it subscribes: the orders it refuses.
    struct Blocklist {
        refused: Vec<u64>,
    }

    #[subscriber("orders")]
    async fn screen(order: &Order, ctx: &mut Context<'_, (), Blocklist>) -> HandlerOutcome {
        if ctx.state().refused.contains(&order.id) {
            return HandlerOutcome::drop();
        }
        HandlerOutcome::ack()
    }

    fn app() -> impl App<State = Blocklist> {
        RustStream::new(AppInfo::new("orders", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(Blocklist { refused: vec![13] }))
            .with_broker(MemoryBroker::new(), |b| b.include(screen))
    }

    // --8<-- [start:start]
    #[tokio::test]
    async fn a_refused_order_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 13 })
            .publish()
            .await?;

        tb.broker::<MemoryBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }
    // --8<-- [end:start]
}

mod start_live {
    use std::error::Error;
    use std::time::Duration;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::Order;

    #[subscriber("orders")]
    async fn accept(order: &Order) -> HandlerOutcome {
        if order.id == 0 {
            return HandlerOutcome::drop();
        }
        HandlerOutcome::ack()
    }

    fn app() -> impl App<State = ()> {
        RustStream::new(AppInfo::new("orders", "0.1.0"))
            .with_broker(MemoryBroker::new(), |b| b.include(accept))
    }

    /// One body for every mode: only the start call differs.
    async fn accepts_an_order(tb: TestApp<()>) -> Result<(), Box<dyn Error>> {
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 7 })
            .publish()
            .await?;

        tb.broker::<MemoryBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn in_process() -> Result<(), Box<dyn Error>> {
        accepts_an_order(TestApp::start(app()).await?).await
    }

    // --8<-- [start:start-live]
    #[tokio::test]
    async fn against_the_stand() -> Result<(), Box<dyn Error>> {
        accepts_an_order(TestApp::start_live(app()).await?).await
    }

    #[tokio::test]
    async fn against_a_distant_stand() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start_live_within(app(), Duration::from_secs(30)).await?;
        accepts_an_order(tb).await
    }
    // --8<-- [end:start-live]
}

mod other_dependencies {
    use std::collections::HashMap;
    use std::error::Error;
    use std::future::ready;

    use ruststream::memory::MemoryPublisher;
    use ruststream::memory::prelude::*;
    use ruststream::testing::{TestApp, TestError};
    use serde::{Deserialize, Serialize};
    use tokio::task;

    use super::Order;

    #[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
    #[outgoing(name = "quotes")]
    struct Quote {
        order_id: u64,
        cents: u32,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("the catalog is unreachable")]
    struct CatalogError;

    /// Where the prices come from. It is loaded before the service subscribes.
    trait Catalog: Sized + Send + Sync + 'static {
        fn load(self) -> impl Future<Output = Result<Self, CatalogError>> + Send;
        fn cents(&self, order_id: u64) -> Option<u32>;
    }

    /// The catalog service the production app reads from.
    struct HttpCatalog {
        url: &'static str,
        prices: HashMap<u64, u32>,
    }

    impl Catalog for HttpCatalog {
        async fn load(self) -> Result<Self, CatalogError> {
            // Stands in for the network call to `url`. No catalog runs beside this example, so the
            // call fails.
            let _ = (self.url, self.prices);
            task::yield_now().await;
            Err(CatalogError)
        }

        fn cents(&self, order_id: u64) -> Option<u32> {
            self.prices.get(&order_id).copied()
        }
    }

    struct Pricing<C> {
        catalog: C,
        quotes: MemoryPublisher,
    }

    #[subscriber("orders")]
    async fn price<C: Catalog>(
        order: &Order,
        ctx: &mut Context<'_, (), Pricing<C>>,
    ) -> HandlerOutcome {
        let pricing = ctx.state();
        let Some(cents) = pricing.catalog.cents(order.id) else {
            return HandlerOutcome::drop();
        };
        let quote = Quote {
            order_id: order.id,
            cents,
        };
        if pricing.quotes.message(&quote).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
        HandlerOutcome::ack()
    }

    fn app<C: Catalog>(catalog: C) -> impl App<State = Pricing<C>> {
        let broker = MemoryBroker::new();
        let quotes = broker.publisher();
        RustStream::new(AppInfo::new("pricing", "0.1.0"))
            .on_startup(async move |()| {
                let catalog = catalog.load().await?;
                Ok::<_, CatalogError>(Pricing { catalog, quotes })
            })
            .with_broker(broker, |b| b.include(price::<C>))
    }

    // --8<-- [start:other-dependencies]
    /// The test's catalog: the prices are already there.
    struct FixedCatalog(HashMap<u64, u32>);

    impl Catalog for FixedCatalog {
        fn load(self) -> impl Future<Output = Result<Self, CatalogError>> + Send {
            ready(Ok(self))
        }

        fn cents(&self, order_id: u64) -> Option<u32> {
            self.0.get(&order_id).copied()
        }
    }

    #[tokio::test]
    async fn an_order_is_quoted_from_the_catalog() -> Result<(), Box<dyn Error>> {
        let catalog = FixedCatalog(HashMap::from([(7, 1250)]));
        let tb = TestApp::start(app(catalog)).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 7 })
            .publish()
            .await?;

        tb.broker::<MemoryBroker>()
            .published::<Quote>("quotes")
            .assert_called_once()
            .with(&Quote {
                order_id: 7,
                cents: 1250,
            });
        Ok(())
    }
    // --8<-- [end:other-dependencies]

    #[tokio::test]
    async fn the_service_does_not_start_without_its_catalog() {
        let started = TestApp::start(app(HttpCatalog {
            url: "http://catalog.internal",
            prices: HashMap::new(),
        }))
        .await;
        assert!(matches!(started, Err(TestError::Startup(_))));
    }
}

mod shutdown {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::runtime::RustStreamError;
    use ruststream::testing::TestApp;

    use super::Order;

    #[subscriber("orders")]
    async fn fulfil(order: &Order) -> HandlerOutcome {
        assert_ne!(order.id, 0, "an order without an id reached fulfilment");
        HandlerOutcome::ack()
    }

    fn app() -> impl App<State = ()> {
        RustStream::new(AppInfo::new("orders", "0.1.0"))
            .with_broker(MemoryBroker::new(), |b| b.include(fulfil))
    }

    // --8<-- [start:shutdown]
    #[tokio::test]
    async fn a_healthy_run_shuts_down_cleanly() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 7 })
            .publish()
            .await?;

        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_panic_is_reported_at_shutdown() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 0 })
            .publish()
            .await?;

        assert!(matches!(
            tb.shutdown().await,
            Err(RustStreamError::Dispatch(_))
        ));
        Ok(())
    }
    // --8<-- [end:shutdown]
}

// The scenarios are the tests above; the command in the header runs them.
fn main() {}
