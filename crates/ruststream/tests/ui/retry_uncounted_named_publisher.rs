use bare_queue::{BarePublish, Orders};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
use ruststream::{nonzero, subscriber};
use serde::Deserialize;

#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[subscriber(Orders {})]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

// The default has headers, and the publisher this registration names has none.
fn main() {
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(work)
            .max_attempts(nonzero!(3u32))
            .out_retry(BarePublish)
    });
}
