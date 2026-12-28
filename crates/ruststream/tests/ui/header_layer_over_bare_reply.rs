//! A header layer on the app over a reply sent to a queue without headers.
use bare_queue::{BarePublish, Trace};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{AppInfo, RustStream};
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
    let _ = RustStream::new(AppInfo::new("app", "0.1.0"))
        .publish_layer(Trace)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(confirm).out_reply(BarePublish)
        });
}
