//! The same inside a handler generic over its adapters: the error sits on `.request()`, and the
//! publisher is printed with the entry the slot's bound asks for.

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

trait Pricing: Send + Sync + 'static {
    const FLOOR: u64;
}

#[subscriber("orders")]
async fn price<P: Pricing>(order: &Order, Out(pricing): Out<impl Publisher>) -> HandlerOutcome {
    match pricing.message(&QuoteRequest { id: order.id }).request().response().await {
        Ok(quote) if quote.price > P::FLOOR => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

fn main() {}
