//! A header layer on a router over retry copies that leave through a queue without headers.
use bare_queue::{BarePublish, Trace};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{AppInfo, HandlerOutcome, Router, RustStream};
use ruststream::subscriber;
use serde::Deserialize;
#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[subscriber("orders")]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        let router = Router::<MemoryBroker>::new()
            .publish_layer(Trace)
            .include(work)
            .out_retry(BarePublish)
            .build();
        b.include_router(router)
    });
}
