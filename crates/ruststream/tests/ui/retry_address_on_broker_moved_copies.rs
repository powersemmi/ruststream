//! A descriptor whose broker moves the delivery itself has no address to publish a copy to.

use ruststream::memory::{ConnectedMemoryBroker, MemoryError, MemorySubscriber};
use ruststream::{
    BrokerMoves, RedeliveryAddress, RedeliveryAddressed, Subscribe, SubscriptionSource,
};

struct Stream;

impl SubscriptionSource<ConnectedMemoryBroker> for Stream {
    type Subscriber = MemorySubscriber;
    type Copies = BrokerMoves;

    fn name(&self) -> &str {
        "stream"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "stream").await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Stream {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("stream"))
    }
}

fn main() {}
