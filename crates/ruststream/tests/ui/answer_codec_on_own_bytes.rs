//! A codec named for an answer that constructs itself from its payload: it would be silently
//! ignored, so naming it does not compile.

use std::convert::Infallible;

use ruststream::codec::JsonCodec;
use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}

#[derive(Deserialized)]
#[wire(decode = receipt)]
struct Receipt(usize);

fn receipt(payload: &[u8]) -> Result<Receipt, Infallible> {
    Ok(Receipt(payload.len()))
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "quotes.ask", response = Receipt)]
struct Ask {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Ask)]
struct Pricing;

#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let ask = Ask { id: order.id };
    match pricing
        .message(&ask)
        .request()
        .codec(JsonCodec)
        .response()
        .await
    {
        Ok(receipt) if receipt.0 > 0 => HandlerOutcome::ack(),
        _ => HandlerOutcome::retry(),
    }
}

fn main() {}
