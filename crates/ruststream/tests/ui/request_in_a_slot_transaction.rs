//! `.request()` inside a slot's transaction, on a publisher that has both capabilities: the scope
//! only publishes, for its request would wait for a response the open transaction holds back.

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}

#[derive(Deserialize)]
struct Quote {
    price: u64,
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

#[subscriber("orders")]
async fn price(
    order: &Order,
    Out(pricing): Out<impl TransactionalPublisher + Requester, Pricing>,
) -> HandlerOutcome {
    let Ok(scope) = pricing.begin().await else {
        return HandlerOutcome::retry();
    };
    match scope.message(&QuoteRequest { id: order.id }).request().response().await {
        Ok(quote) if quote.price > 0 => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

fn main() {}
