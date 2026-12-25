use bare_queue::PlainList;
use ruststream::memory::{MemoryBroker, MemoryPublish};
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
use ruststream::{nonzero, subscriber};
use serde::Deserialize;

#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[subscriber(PlainList {})]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

// The subscription reads the payload alone: a publisher with headers cannot give it a count.
fn main() {
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(work)
            .max_attempts(nonzero!(3u32))
            .out_retry(MemoryPublish)
    });
}
