//! The service of `examples/testing_stand_ins.rs` written without the `macros` feature, under the
//! same tests.
//!
//! ```text
//! cargo test --example manual_testing_stand_ins --no-default-features --features testing,memory,json,tokio
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

/// A message with its destination and no headers, what `#[derive(Outgoing)]` writes.
macro_rules! message {
    ($name:ident { $($field:ident: $ty:ty),* }, $form:ty, $destination:literal) => {
        #[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
        struct $name {
            $($field: $ty),*
        }

        impl OutgoingDestination for $name {
            type Form = $form;

            const DESTINATION: &'static str = $destination;
        }

        impl MessageHeaders for $name {
            type Contract = NoHeaders;
        }
    };
}

message!(Opened { service: String }, FixedName, "pricing.opened");
message!(Order { id: u64 }, FixedName, "orders");
message!(QuoteRequest { id: u64 }, FixedName, "quotes.request");
message!(Quote { price: u64 }, CallerName, "");
message!(
    Priced {
        id: u64,
        price: u64
    },
    FixedName,
    "orders.priced"
);

impl MessageResponse for QuoteRequest {
    type Response = Quote;
}

struct Pricing;

impl OutSlot for Pricing {
    const NAME: &'static str = "Pricing";
    type Destination = Reads;
}

impl PublishedThrough<Pricing> for QuoteRequest {}
impl PublishedThrough<Pricing> for Priced {}

struct Price;

impl<P> Handle<Order, (), Outs<(P,)>> for Price
where
    P: OutEntry<Pricing, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let pricing = outs.get(Pricing);
        let request = QuoteRequest { id: order.id };
        let quote = pricing
            .message(&request)
            .request()
            .response()
            .await
            .map_err(|_| HandlerOutcome::drop())?;
        let priced = Priced {
            id: order.id,
            price: quote.price,
        };
        pricing
            .message(&priced)
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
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
        .include(subscriber("orders", Price).build())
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

    use super::{Opened, Order, Price, Priced, Pricing, Quote, QuoteRequest, app};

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
                b.include(subscriber("orders", Price).build())
                    .out(Pricing, Request)
            })
            .with_broker_labeled("us", MemoryBroker::new(), |b| {
                b.include(subscriber("orders", Price).build())
                    .out(Pricing, Request)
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
    struct QuoteSlowly;

    // Generic over the state: a test mounts it beside an app whose state type it does not name.
    impl<State: Send + Sync> Handle<QuoteRequest, Quote, (), (), State> for QuoteSlowly {
        async fn handle(
            &self,
            request: &QuoteRequest,
            _outs: &(),
            _ctx: &mut Context<'_, (), State>,
        ) -> Result<Quote, HandlerOutcome> {
            time::sleep(Duration::from_secs(1)).await;
            Ok(Quote {
                price: request.id * 10,
            })
        }
    }

    // --8<-- [start:include]
    // The paused clock passes the second as soon as nothing else can run.
    #[tokio::test(start_paused = true)]
    async fn an_order_waits_for_a_slow_quote() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(app(), |stand_ins| {
            stand_ins.broker::<MemoryBroker>().include(
                Router::<MemoryBroker>::new()
                    .include(
                        // The builder wants a state type named; the handler serves any state, so `()` does.
                        subscriber::<_, _, _, _, _, (), _>("quotes.request", QuoteSlowly)
                            .reply()
                            // `quotes.unrouted` takes the response to a request that names no address.
                            .to("quotes.unrouted")
                            .build(),
                    )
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
