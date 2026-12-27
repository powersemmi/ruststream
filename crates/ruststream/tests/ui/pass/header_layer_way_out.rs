//! The way out: the header layer on a router of the queues that have headers, the queue without
//! them in the scope, and on the app a layer that writes no header.
#[path = "../../support/bare_queue.rs"]
mod bare_queue;

use std::error::Error;

use bare_queue::{BarePublish, Trace};
use ruststream::memory::MemoryBroker;
use ruststream::runtime::{
    AppInfo, BareOutgoing, BarePublishLayer, BarePublishNext, HandlerOutcome, PublishPipeline,
    Router, RouterDef, RustStream,
};
use ruststream::{Outgoing, Publisher, subscriber};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct Counting;

impl BarePublishLayer for Counting {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        next.run(out).await
    }
}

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
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

#[subscriber("work")]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn headered() -> impl RouterDef<MemoryBroker> {
    Router::new().publish_layer(Trace).include(confirm).build()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0"))
        .publish_layer(Counting)
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(headered())
                .include(work)
                .out_retry(BarePublish)
        });
}
