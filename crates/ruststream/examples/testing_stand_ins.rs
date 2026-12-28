//! Testing a service whose other side is another service: stand-ins respond to its requests and
//! receive what it publishes, and the app stays as it is. The scenarios are tests.
//!
//! ```text
//! cargo test --example testing_stand_ins --features testing,macros,memory,json
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Quote {
    price: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.priced")]
struct Priced {
    id: u64,
    price: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "pricing.opened")]
struct Opened {
    service: String,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest, Priced)]
struct Pricing;

#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let request = QuoteRequest { id: order.id };
    let Ok(quote) = pricing.message(&request).request().response().await else {
        return HandlerOutcome::drop();
    };
    let priced = Priced {
        id: order.id,
        price: quote.price,
    };
    match pricing.message(&priced).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// The service alone: the one that responds to its requests is another service.
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.after_startup(Publish, async move |publisher| {
            let opened = Opened {
                service: "orders".to_owned(),
            };
            publisher.message(&opened).publish().await
        })
        .include(price)
        .out(Pricing, Request)
    })
}

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::Duration;

    use ruststream::memory::prelude::*;
    use ruststream::testing::{BrokerHandle, StandIns, TestApp};
    use tokio::time;

    use super::{Opened, Order, Priced, Pricing, Quote, QuoteRequest, app, price};

    // --8<-- [start:respond]
    #[tokio::test]
    async fn an_order_is_priced_by_a_stand_in() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(app(), |stand_ins| {
            stand_ins
                .broker::<MemoryBroker>()
                .respond("quotes.request", |request: &QuoteRequest| Quote {
                    price: request.id * 10,
                })
                .receive("orders.priced", |_: &Priced| HandlerOutcome::ack());
        })
        .await?;
        let broker = tb.broker::<MemoryBroker>();
        broker.message(&Order { id: 4 }).publish().await?;

        broker
            .subscriber("quotes.request")
            .assert_called_once()
            .with(&QuoteRequest { id: 4 });
        broker
            .subscriber("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 })
            .settled(HandlerOutcome::ack());
        Ok(())
    }
    // --8<-- [end:respond]

    /// The same service in two regions, each on a broker of its own under a label.
    fn regional_app() -> impl App {
        RustStream::new(AppInfo::new("orders", "0.1.0"))
            .with_broker_labeled("eu", MemoryBroker::new(), |b| {
                b.include(price).out(Pricing, Request)
            })
            .with_broker_labeled("us", MemoryBroker::new(), |b| {
                b.include(price).out(Pricing, Request)
            })
    }

    // --8<-- [start:labels]
    #[tokio::test]
    async fn each_region_has_its_own_pricing_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(regional_app(), |stand_ins| {
            stand_ins.broker_named::<MemoryBroker>("eu").respond(
                "quotes.request",
                |request: &QuoteRequest| Quote {
                    price: request.id * 10,
                },
            );
            stand_ins.broker_named::<MemoryBroker>("us").respond(
                "quotes.request",
                |request: &QuoteRequest| Quote {
                    price: request.id * 12,
                },
            );
        })
        .await?;

        for (region, price) in [("eu", 40), ("us", 48)] {
            let broker = tb.broker_named(region);
            broker.message(&Order { id: 4 }).publish().await?;
            broker
                .published::<Priced>("orders.priced")
                .assert_called_once()
                .with(&Priced { id: 4, price });
        }
        Ok(())
    }
    // --8<-- [end:labels]

    // --8<-- [start:startup]
    #[tokio::test]
    async fn a_stand_in_receives_what_the_app_publishes_at_startup() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(app(), |stand_ins| {
            stand_ins
                .broker::<MemoryBroker>()
                .receive("pricing.opened", |_: &Opened| HandlerOutcome::ack());
        })
        .await?;
        // What the app published while it started is handled by the time `settle` returns.
        tb.settle().await?;

        tb.broker::<MemoryBroker>()
            .subscriber("pricing.opened")
            .assert_called_once()
            .with(&Opened {
                service: "orders".to_owned(),
            });
        Ok(())
    }
    // --8<-- [end:startup]

    /// The pricing service takes a second to respond.
    // `quotes.unrouted` takes the response to a request that names no address.
    #[subscriber("quotes.request", reply("quotes.unrouted"))]
    async fn quote_slowly(request: &QuoteRequest) -> Quote {
        time::sleep(Duration::from_secs(1)).await;
        Quote {
            price: request.id * 10,
        }
    }

    // --8<-- [start:include]
    // The paused clock passes the second as soon as nothing else can run.
    #[tokio::test(start_paused = true)]
    async fn an_order_waits_for_a_slow_quote() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(app(), |stand_ins| {
            stand_ins.broker::<MemoryBroker>().include(
                Router::<MemoryBroker>::new()
                    .include(quote_slowly)
                    .out_reply(Publish)
                    .transform(ToRequester),
            );
        })
        .await?;
        let broker = tb.broker::<MemoryBroker>();
        broker.message(&Order { id: 4 }).publish().await?;

        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        Ok(())
    }
    // --8<-- [end:include]

    // --8<-- [start:both_modes]
    fn pricing_service<State: Send + Sync + 'static>(stand_ins: &mut StandIns<State>) {
        stand_ins
            .broker::<MemoryBroker>()
            .respond("quotes.request", |request: &QuoteRequest| Quote {
                price: request.id * 10,
            });
    }

    /// One body for every mode: only the start call differs.
    async fn prices_an_order(broker: BrokerHandle<'_>) -> Result<(), Box<dyn Error>> {
        broker.message(&Order { id: 4 }).publish().await?;

        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        Ok(())
    }

    #[tokio::test]
    async fn in_process() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(app(), pricing_service).await?;
        prices_an_order(tb.broker::<MemoryBroker>()).await?;
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn against_the_stand() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with_live(app(), pricing_service).await?;
        prices_an_order(tb.broker::<MemoryBroker>()).await?;
        tb.shutdown().await?;
        Ok(())
    }
    // --8<-- [end:both_modes]
}
