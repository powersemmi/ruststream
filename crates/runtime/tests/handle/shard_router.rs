//! A broker-defined capability on a slot: a paired value that is not a publisher, in the shape
//! of a broker's per-partition producer cache, shared by the attribute and the manual suites.

use crate::common::Event;

use ruststream::PairError;
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};

#[derive(Clone)]
pub(super) struct ShardRouter {
    publisher: MemoryPublisher,
}

/// The broker-defined capability: pick a destination route for a shard. The core knows nothing
/// about it.
pub(super) trait ShardRoutes {
    fn route(&self, shard: u64) -> (&MemoryPublisher, &'static str);
}

impl ShardRoutes for ShardRouter {
    fn route(&self, shard: u64) -> (&MemoryPublisher, &'static str) {
        let dest = if shard.is_multiple_of(2) {
            "slots.route.even"
        } else {
            "slots.route.odd"
        };
        (&self.publisher, dest)
    }
}

// Grafted onto the arena entry once, for every marker, delegating through the entry's
// transparent `Deref`: this is how a broker crate extends the slot vocabulary with its own
// traits. A body holds the entry, so without this impl the capability is reachable by autoderef
// for a method call but never satisfies a trait bound.
impl<M, W: ShardRoutes, E, Pipe, Body> ShardRoutes for Slot<M, W, E, Pipe, Body> {
    fn route(&self, shard: u64) -> (&MemoryPublisher, &'static str) {
        (**self).route(shard)
    }
}

/// The bound the graft buys: a helper generic over the capability, not over the concrete live
/// type, takes the entry a body holds.
// `Send` exactly where the entry is: the multi-thread runner checks it where it mounts the body.
#[allow(clippy::future_not_send)]
pub(super) async fn sent<L: ShardRoutes>(routes: &L, event: &Event) -> bool {
    let (publisher, dest) = routes.route(event.id);
    publisher.message(event).to(dest).publish().await.is_ok()
}

/// The policy half: pure declaration pairing into the router, like a broker's `per_partition()`
/// policy pairs into its producer cache. No `Clone`: resolution consumes it.
pub(super) struct ShardPolicy;

impl PublishPolicy<ConnectedMemoryBroker> for ShardPolicy {
    type Live = ShardRouter;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<Self::Live, PairError> {
        Ok(ShardRouter {
            publisher: Publish.pair(connected).await?,
        })
    }
}
