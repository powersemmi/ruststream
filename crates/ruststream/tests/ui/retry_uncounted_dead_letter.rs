use bare_queue::{BareBroker, Jobs};
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
use ruststream::{subscriber};
use serde::Deserialize;

#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[subscriber(Jobs {})]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

// A lone dead letter needs a count as much as a cap does.
fn main() {
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(BareBroker::default(), |b| {
        b.include(work).dead_letter("jobs.dlq")
    });
}
