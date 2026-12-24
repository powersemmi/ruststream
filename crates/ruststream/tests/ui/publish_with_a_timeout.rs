//! `.timeout(..)` says how long a request waits, so a chain that has it does not end in a
//! publish.

use std::time::Duration;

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
async fn price(order: &Order, Out(pricing): Out<impl Requester>) -> HandlerOutcome {
    let request = QuoteRequest { id: order.id };
    match pricing.message(&request).timeout(Duration::from_secs(1)).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

fn main() {}
