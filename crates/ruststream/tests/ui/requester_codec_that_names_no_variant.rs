//! A handler that names a codec for its answers whose frame cannot name the variants.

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
enum Answer {
    Quote(Quote),
    NotSold(NotSold),
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "quotes.ask", response = Answer)]
struct Ask {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Ask)]
struct Pricing;

#[subscriber("orders")]
async fn price(
    order: &Order,
    Out(pricing): Out<impl Requester<JsonCodec>, Pricing>,
) -> HandlerOutcome {
    let ask = Ask { id: order.id };
    match pricing.message(&ask).request().response().await {
        Ok(Answer::Quote(quote)) if quote.price > 0 => HandlerOutcome::ack(),
        Ok(Answer::NotSold(not_sold)) if not_sold.reason.is_empty() => HandlerOutcome::drop(),
        _ => HandlerOutcome::retry(),
    }
}

fn main() {}
