//! `.request()` through a slot bounded `Publisher`: the error says the publisher sends no
//! requests and which bound does.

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

#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Publisher>) -> HandlerOutcome {
    match pricing.message(&QuoteRequest { id: order.id }).request().response().await {
        Ok(quote) if quote.price > 0 => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

fn main() {}
