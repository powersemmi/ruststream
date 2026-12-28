//! A header layer on the app over batch replies sent to a queue without headers.
use bare_queue::{BarePublish, Trace};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{AppInfo, RustStream, SubscriberSettings};
use ruststream::{Outgoing, nonzero, subscriber};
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
async fn confirm(orders: &[Order]) -> Vec<Receipt> {
    orders
        .iter()
        .map(|order| Receipt { id: order.id })
        .collect()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0"))
        .publish_layer(Trace)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(confirm.batch(nonzero!(8))).out_reply(BarePublish)
        });
}
