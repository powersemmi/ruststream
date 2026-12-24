//! `.response_codec(..)` on a reply: a reply is no request.

use ruststream::codec::CborCodec;
use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}

#[derive(Serialize, Outgoing)]
struct Quote {
    price: u64,
}

#[subscriber("orders", reply("quotes"))]
async fn price(order: &Order) -> Quote {
    Quote { price: order.id }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out_reply(Publish)
            .response_codec(CborCodec)
    })
}

fn main() {
    let _ = app();
}
