use ruststream::Buffered;
use ruststream::memory::{MemoryBroker, MemorySource};
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream, SubscriberSettings};
use ruststream::{nonzero, subscriber};
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

// The memory subscription delivers batches of its own, so there is nothing for `Buffered` to add.
#[subscriber(Buffered::<MemorySource>::new(MemorySource::new("orders")))]
async fn handle(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.iter().map(|order| order.id).count();
    HandlerOutcome::ack()
}

fn main() {
    let _app = RustStream::new(AppInfo::new("app", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(handle.batch(nonzero!(64)))
        });
}
