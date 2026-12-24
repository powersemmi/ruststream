//! `.response_codec(..)` is named once per slot.

use ruststream::codec::{CborCodec, JsonCodec};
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
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    match pricing
        .message(&QuoteRequest { id: order.id })
        .request()
        .response()
        .await
    {
        Ok(quote) if quote.price > 0 => HandlerOutcome::ack(),
        _ => HandlerOutcome::retry(),
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .response_codec(CborCodec)
            .response_codec(JsonCodec)
    })
}

fn main() {
    let _ = app();
}
