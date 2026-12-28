//! Code generic over the publish pipeline or over a publish layer compiles.
#[path = "../../support/bare_queue.rs"]
mod bare_queue;

use bare_queue::Trace;
use ruststream::memory::MemoryPublisher;
use ruststream::memory::prelude::*;
use ruststream::runtime::{Identity, OutPipeline, PublishIdentity, PublishLayer, PublishPipeline};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}
#[derive(Serialize, Outgoing)]
struct Receipt {
    id: u64,
}
#[subscriber("orders", reply("receipts"))]
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}
#[subscriber("audit")]
async fn audit(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn pipe<P>(app: RustStream<Identity, (), P>) -> impl App
where
    P: PublishPipeline + OutPipeline<MemoryPublisher> + Clone + Send + 'static,
{
    app.with_broker(MemoryBroker::new(), |b| b.include(audit).include(confirm))
}
fn layer<L>(l: L) -> impl App
where
    L: PublishLayer + Clone + Send + 'static,
{
    RustStream::new(AppInfo::new("a", "1"))
        .publish_layer(l)
        .with_broker(MemoryBroker::new(), |b| b.include(audit).include(confirm))
}
fn main() {
    let _ = layer(Trace);
    let _ = pipe::<PublishIdentity>;
}
