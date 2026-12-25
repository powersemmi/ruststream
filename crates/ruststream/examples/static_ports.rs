//! Static ports: the adapters stand behind one type parameter, the app is built for a set of
//! them, and nothing is dispatched through `dyn`. The scenarios are tests.
//!
//! ```text
//! cargo test --example static_ports --features testing,macros,memory,json
//! ```

// A plain build compiles the service; the test that uses it exists only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
    items: u64,
}

mod checkout {
    use std::convert::Infallible;
    use std::error::Error;
    use std::future::ready;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::Order;

    // --8<-- [start:ports]
    /// A warehouse that answers whether it could set the items aside.
    trait Stock: Clone + Send + Sync + 'static {
        fn reserve(&self, order: &Order) -> impl Future<Output = bool> + Send;
    }

    /// A payment provider that answers whether it took the money.
    trait Payments: Clone + Send + Sync + 'static {
        fn charge(&self, order: &Order) -> impl Future<Output = bool> + Send;
    }

    /// One set of adapters, named by a single type.
    trait Ports: Clone + Send + Sync + 'static {
        type Stock: Stock;
        type Payments: Payments;
    }

    #[derive(Clone)]
    struct Warehouse;

    impl Stock for Warehouse {
        fn reserve(&self, order: &Order) -> impl Future<Output = bool> + Send {
            ready(order.items > 0)
        }
    }

    #[derive(Clone)]
    struct CardGateway;

    impl Payments for CardGateway {
        fn charge(&self, _order: &Order) -> impl Future<Output = bool> + Send {
            ready(true)
        }
    }

    #[derive(Clone)]
    struct Production;

    impl Ports for Production {
        type Stock = Warehouse;
        type Payments = CardGateway;
    }

    /// The service the handler works with.
    #[derive(Clone)]
    struct Checkout<P: Ports> {
        stock: P::Stock,
        payments: P::Payments,
    }

    struct AppState<P: Ports> {
        checkout: Checkout<P>,
    }

    // `#[derive(FromRef)]` takes no generic struct, so the impl is written by hand.
    impl<P: Ports> FromRef<AppState<P>> for Checkout<P> {
        fn from_ref(state: &AppState<P>) -> Self {
            state.checkout.clone()
        }
    }

    #[subscriber("orders")]
    async fn accept<P: Ports>(
        order: &Order,
        State(checkout): State<Checkout<P>>,
    ) -> HandlerOutcome {
        if checkout.stock.reserve(order).await && checkout.payments.charge(order).await {
            return HandlerOutcome::ack();
        }
        HandlerOutcome::drop()
    }

    fn app<P: Ports>(stock: P::Stock, payments: P::Payments) -> impl App {
        let checkout = Checkout::<P> { stock, payments };
        RustStream::new(AppInfo::new("orders", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(AppState { checkout }))
            .with_broker(MemoryBroker::new(), |b| b.include(accept::<P, _>))
    }

    /// The service names its set once; everything behind it is compiled for that set.
    fn production() -> impl App {
        app::<Production>(Warehouse, CardGateway)
    }
    // --8<-- [end:ports]

    /// The test's set: the same warehouse, and a provider that declines every card.
    #[derive(Clone)]
    struct Declining;

    #[derive(Clone)]
    struct DeclinedCard;

    impl Payments for DeclinedCard {
        fn charge(&self, _order: &Order) -> impl Future<Output = bool> + Send {
            ready(false)
        }
    }

    impl Ports for Declining {
        type Stock = Warehouse;
        type Payments = DeclinedCard;
    }

    #[tokio::test]
    async fn the_production_set_accepts_the_order() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(production()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 7, items: 3 })
            .to("orders")
            .publish()
            .await?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        Ok(())
    }

    #[tokio::test]
    async fn a_declined_payment_drops_the_order() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app::<Declining>(Warehouse, DeclinedCard)).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 7, items: 3 })
            .to("orders")
            .publish()
            .await?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }
}

// The scenarios are the tests above; the command in the header runs them.
fn main() {}
