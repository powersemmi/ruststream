//! A handler that names a codec for its responses whose frame cannot name the variants.

use ruststream::codec::JsonCodec;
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

#[derive(Deserialize, MessageInfo)]
struct NotSold {
    reason: String,
}

/// The frame of the codec names the variant.
#[derive(InMessages)]
#[in_messages(by_codec)]
enum Response {
    Quote(Quote),
    NotSold(NotSold),
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Response)]
struct QuoteRequest {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

#[subscriber("orders")]
async fn price(
    order: &Order,
    Out(pricing): Out<impl Requester<JsonCodec>, Pricing>,
) -> HandlerOutcome {
    let request = QuoteRequest { id: order.id };
    match pricing.message(&request).request().response().await {
        Ok(Response::Quote(quote)) if quote.price > 0 => HandlerOutcome::ack(),
        Ok(Response::NotSold(not_sold)) if not_sold.reason.is_empty() => HandlerOutcome::drop(),
        _ => HandlerOutcome::retry(),
    }
}

fn main() {}
