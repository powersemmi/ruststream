//! A dead letter leaves through the publisher of the retry copies, under the same layers.
use bare_queue::{BareBroker, CountedJobs, Trace};
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
use ruststream::subscriber;
use serde::Deserialize;
#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[subscriber(CountedJobs {})]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0"))
        .publish_layer(Trace)
        .with_broker(BareBroker::default(), |b| {
            b.include(work).dead_letter("dead")
        });
}
