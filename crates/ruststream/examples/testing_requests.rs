//! Testing a handler that sends a request and the one that responds: both sides of the request,
//! and a request nobody responds to. The scenarios are tests.
//!
//! ```text
//! cargo test --example testing_requests --features testing,macros,memory,json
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

#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote_price(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .include(quote_price)
            .out_reply(Publish)
            .transform(ToRequester)
    })
}

/// The requesting service alone: the one that responds is another service, and it is down.
fn alone() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price).out(Pricing, Request)
    })
}

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Order, Priced, Pricing, Quote, QuoteRequest, alone, app};

    // --8<-- [start:both_sides]
    #[tokio::test]
    async fn an_order_is_priced_with_the_quote() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker.message(&Order { id: 4 }).publish().await?;

        // The request, with the handler that responds to it.
        broker
            .subscriber("quotes.request")
            .assert_called_once()
            .with(&QuoteRequest { id: 4 })
            .settled(HandlerOutcome::ack());
        // What the requesting handler made of the response. Its slot shows the request as well.
        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        tb.out::<Pricing>().assert_called(2);
        Ok(())
    }
    // --8<-- [end:both_sides]

    // --8<-- [start:response]
    #[tokio::test]
    async fn a_quote_is_ten_times_the_id() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        // Published, the request names no address, so the response goes to the name of the mount
        // site.
        broker.message(&QuoteRequest { id: 7 }).publish().await?;

        broker
            .published::<Quote>("quotes.unrouted")
            .assert_called_once()
            .with(&Quote { price: 70 });
        Ok(())
    }
    // --8<-- [end:response]

    // --8<-- [start:nobody]
    #[tokio::test(start_paused = true)]
    async fn an_order_nobody_prices_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(alone()).await?;
        let broker = tb.broker::<MemoryBroker>();
        // The handler waits ten seconds for its response. On a paused clock they pass as soon as
        // nothing of the app can run, so the publish returns at once.
        broker.message(&Order { id: 4 }).publish().await?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }
    // --8<-- [end:nobody]
}
