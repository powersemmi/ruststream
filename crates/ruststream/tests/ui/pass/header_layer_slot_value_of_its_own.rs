//! A slot value that is no `Publisher`, reached through a trait of its own, mounts under a header
//! layer: the layer is matched with a queue only where the slot publishes.
#[path = "../../support/bare_queue.rs"]
mod bare_queue;

use bare_queue::Trace;
use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker};
use ruststream::runtime::{AppInfo, HandlerOutcome, Out, OutPipeline, RustStream, Slot};
use ruststream::{OutSlot, PairError, PublishPolicy, subscriber};
use serde::Deserialize;

/// What the slot hands the body: no publisher of its own.
struct Lanes;

#[derive(Clone, Copy)]
struct LanesPolicy;

impl PublishPolicy<ConnectedMemoryBroker> for LanesPolicy {
    type Live = Lanes;

    async fn pair(self, _: &ConnectedMemoryBroker) -> Result<Lanes, PairError> {
        Ok(Lanes)
    }
}

trait PartitionLanes: Send + Sync {
    fn lane(&self, partition: u32) -> u32;
}

impl PartitionLanes for Lanes {
    fn lane(&self, partition: u32) -> u32 {
        partition
    }
}

impl<M, L, EncodeCodec, Pipe, Body> PartitionLanes for Slot<M, L, EncodeCodec, Pipe, Body>
where
    L: PartitionLanes,
    EncodeCodec: Send + Sync,
    Pipe: OutPipeline<L>,
{
    fn lane(&self, partition: u32) -> u32 {
        (**self).lane(partition)
    }
}

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[derive(OutSlot)]
struct Partitions;

#[subscriber("orders")]
async fn mirror(order: &Order, Out(lanes): Out<impl PartitionLanes, Partitions>) -> HandlerOutcome {
    let _ = lanes.lane(order.id);
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("app", "0.1.0"))
        .publish_layer(Trace)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(mirror).out(Partitions, LanesPolicy)
        });
}
