use bare_queue::{BareBroker, Jobs};
use ruststream::runtime::{AppInfo, HandlerOutcome, Router, RouterDef, RustStream};
use ruststream::{nonzero, subscriber};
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

fn orders() -> impl RouterDef<BareBroker> {
    Router::<BareBroker>::new()
        .include(work)
        .max_attempts(nonzero!(3u32))
        .build()
}

fn main() {
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(BareBroker::default(), |b| {
        b.include_router(orders())
    });
}
