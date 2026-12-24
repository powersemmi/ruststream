//! `.request()` on a message that declares no `response`: the error names the message and the
//! attribute it lacks.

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
#[outgoing(name = "quotes.request")]
struct QuoteRequest {
    id: u64,
}

#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Requester>) -> HandlerOutcome {
    let quote: Result<Quote, _> = pricing.message(&QuoteRequest { id: order.id }).request().response().await;
    match quote {
        Ok(quote) if quote.price > 0 => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

fn main() {}
