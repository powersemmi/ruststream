//! A lone `dead_letter(..)` allows one attempt, so nothing counts and nothing has to: it mounts on
//! a subscription that reads the payload alone and through a publisher that writes it alone.

use ruststream::runtime::{AppInfo, HandlerOutcome, Router, RustStream};
use ruststream::{memory::MemoryBroker, subscriber};
use serde::Deserialize;

#[path = "../../support/bare_queue.rs"]
mod bare_queue;

use bare_queue::{BareBroker, BarePublish, Jobs, PlainList};

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[subscriber(Jobs {})]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(PlainList {})]
async fn drain(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _app = RustStream::new(AppInfo::new("app", "0.1.0"))
        .with_broker(BareBroker::default(), |b| {
            b.include(work).dead_letter("jobs.dlq")
        })
        .with_broker(MemoryBroker::new(), |b| {
            b.include(drain)
                .dead_letter("list.dlq")
                .out_retry(BarePublish)
        });
    let _other = RustStream::new(AppInfo::new("app", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(Router::new().include(drain).dead_letter("list.dlq").build())
        });
}
