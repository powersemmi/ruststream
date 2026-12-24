//! `.response_codec(..)` on a slot whose policy only publishes: no response comes back.

use ruststream::codec::CborCodec;
use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}

#[derive(Deserialize, MessageInfo)]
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
async fn price(order: &Order, Out(pricing): Out<impl Publisher, Pricing>) -> HandlerOutcome {
    match pricing.message(&QuoteRequest { id: order.id }).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Publish)
            .response_codec(CborCodec)
    })
}

fn main() {
    let _ = app();
}
