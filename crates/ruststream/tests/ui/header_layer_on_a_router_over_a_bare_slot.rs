//! A router built by a function is judged where the function returns it.
use bare_queue::{BarePublish, Trace};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{AppInfo, HandlerOutcome, Out, Router, RouterDef, RustStream};
use ruststream::{OutSlot, Outgoing, Publisher, subscriber};
use serde::{Deserialize, Serialize};
#[path = "../support/bare_queue.rs"]
mod bare_queue;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "audit")]
struct Audited {
    id: u32,
}

#[derive(OutSlot)]
#[publishes(Audited)]
struct Audit;

#[subscriber("orders")]
async fn mirror(order: &Order, Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    if audit
        .message(&Audited { id: order.id })
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

fn routes() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .publish_layer(Trace)
        .include(mirror)
        .out(Audit, BarePublish)
        .build()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(routes()));
}
