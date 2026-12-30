//! `Requester`: a handler sends a request and gets the response another handler returns, on a
//! broker that brings responses back to the requester. The scenarios are tests.
//!
//! ```text
//! cargo test --example requester --features testing,macros,memory,json
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::runtime::RequestError;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.waiting")]
struct Waiting {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.priced")]
struct Priced {
    id: u64,
    price: u64,
}

// --8<-- [start:request]
/// The request names the type of its response.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Quote {
    price: u64,
}
// --8<-- [end:request]

#[derive(OutSlot)]
#[publishes(QuoteRequest, Waiting, Priced, StockRequest)]
struct Pricing;

// --8<-- [start:requester]
#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let quote = match pricing
        .message(&QuoteRequest { id: order.id })
        .request()
        .response()
        .await
    {
        Ok(quote) => quote,
        // The response is not a quote, and the next one would not be either.
        Err(RequestError::Decode(_)) => return HandlerOutcome::drop(),
        // No response came: the next attempt may get one.
        Err(_) => return HandlerOutcome::retry(),
    };
    let priced = Priced {
        id: order.id,
        price: quote.price,
    };
    if pricing.message(&priced).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}
// --8<-- [end:requester]

// --8<-- [start:between]
#[subscriber("orders.slow")]
async fn price_later(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    // The request is sent here, and waits two seconds for its response.
    let request = QuoteRequest { id: order.id };
    let sending = pricing.message(&request).timeout(Duration::from_secs(2));
    let Ok(sent) = sending.request().await else {
        return HandlerOutcome::retry();
    };
    // The handler goes on while the response is on its way.
    if pricing
        .message(&Waiting { id: order.id })
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    // A response that came in the meantime waits in the sent request.
    let Ok(quote) = sent.response().await else {
        return HandlerOutcome::retry();
    };
    let priced = Priced {
        id: order.id,
        price: quote.price,
    };
    if pricing.message(&priced).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}
// --8<-- [end:between]

// --8<-- [start:enum]
#[derive(Debug, PartialEq, Deserialize, Serialize, MessageInfo)]
struct InStock {
    left: u32,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, MessageInfo)]
struct SoldOut {
    back_in_days: u32,
}

/// One of two responses: the first variant that decodes.
#[derive(Debug, InMessages)]
enum Stock {
    InStock(InStock),
    SoldOut(SoldOut),
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "stock.request", response = Stock)]
struct StockRequest {
    id: u64,
}

#[subscriber("orders.stock")]
async fn reserve(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let request = StockRequest { id: order.id };
    match pricing.message(&request).request().response().await {
        Ok(Stock::InStock(stock)) => {
            tracing::info!(order.id, stock.left, "reserved");
            HandlerOutcome::ack()
        }
        Ok(Stock::SoldOut(sold_out)) => {
            tracing::info!(order.id, sold_out.back_in_days, "sold out");
            HandlerOutcome::drop()
        }
        Err(_) => HandlerOutcome::retry(),
    }
}
// --8<-- [end:enum]

/// What the stock service responds with once nothing is left.
#[derive(Serialize, Outgoing)]
struct NothingLeft {
    back_in_days: u32,
}

#[subscriber("stock.request", reply("stock.unrouted"))]
async fn check_stock(request: &StockRequest) -> NothingLeft {
    tracing::info!(request.id, "nothing left");
    NothingLeft { back_in_days: 3 }
}

// --8<-- [start:responder]
/// Returns the response and nothing else.
#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote_price(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}
// --8<-- [end:responder]

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        // The broker's request policy: its live publisher sends requests.
        b.include_router(other_requests())
            .include(price)
            .out(Pricing, Request)
            // Each reply goes to the address its request names.
            .include(quote_price)
            .out_reply(Publish)
            .transform(ToRequester)
    })
}
// --8<-- [end:app]

/// The other requesters of this file, and the stock service that responds to one of them.
fn other_requests() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(price_later)
        .out(Pricing, Request)
        .include(reserve)
        .out(Pricing, Request)
        .include(check_stock)
        .out_reply(Publish)
        .transform(ToRequester)
        .build()
}

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, error::Error, sync::Arc};

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;
    use ruststream::{ConnectedBroker, nonzero};
    use tokio::sync::Notify;

    use super::{Order, Priced, Pricing, QuoteRequest, Waiting, app, price};

    #[tokio::test]
    async fn an_order_is_priced_by_the_quote_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 4 })
            .to("orders")
            .publish()
            .await?;

        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        broker
            .subscriber("quotes.request")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        Ok(())
    }

    #[tokio::test]
    async fn the_handler_works_on_while_the_request_is_out() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 4 })
            .to("orders.slow")
            .publish()
            .await?;

        broker
            .published::<Waiting>("orders.waiting")
            .assert_called_once()
            .with(&Waiting { id: 4 });
        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        Ok(())
    }

    #[tokio::test]
    async fn an_order_nothing_is_left_for_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 4 })
            .to("orders.stock")
            .publish()
            .await?;

        broker
            .subscriber("orders.stock")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }

    #[derive(Clone, FromRef)]
    struct Asked {
        asked: Arc<Notify>,
    }

    /// A quote service that takes a request and never responds.
    #[subscriber("quotes.request")]
    async fn silent_quotes(_request: &QuoteRequest, State(asked): State<Arc<Notify>>) {
        asked.notify_one();
    }

    #[tokio::test]
    async fn an_order_is_retried_when_the_broker_fails_before_the_quote()
    -> Result<(), Box<dyn Error>> {
        let asked = Arc::new(Notify::new());
        let state = Asked {
            asked: Arc::clone(&asked),
        };
        let bus = MemoryBroker::new();
        let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(state))
            .with_broker(bus.clone(), |b| {
                b.include(price)
                    // The shut-down bus redelivers the retry at once: one attempt ends the test.
                    .max_attempts(nonzero!(1u32))
                    .out(Pricing, Request)
                    .include(silent_quotes)
            });
        let tb = TestApp::start(app).await?;
        let broker = tb.broker::<MemoryBroker>();
        let order = Order { id: 4 };
        // The broker goes away while the handler waits for the quote.
        let (published, closed) =
            tokio::join!(broker.message(&order).to("orders").publish(), async {
                asked.notified().await;
                bus.connect().await?.shutdown().await
            });
        published?;
        closed?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::retry());
        Ok(())
    }
}
