//! A header layer on a router over a reply sent to a queue without headers.
use bare_queue::{BarePublish, Trace};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{AppInfo, Router, RustStream};
use ruststream::{Outgoing, subscriber};
use serde::{Deserialize, Serialize};
#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "receipts")]
struct Receipt {
    id: u32,
}

#[subscriber("orders", reply)]
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        let router = Router::<MemoryBroker>::new()
            .publish_layer(Trace)
            .include(confirm)
            .out_reply(BarePublish)
            .build();
        b.include_router(router)
    });
}
