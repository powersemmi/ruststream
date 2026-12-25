//! A descriptor whose copy path says the broker keeps no count cannot report which of its values
//! count.

use ruststream::memory::{ConnectedMemoryBroker, MemoryError, MemorySubscriber};
use ruststream::{AddressedCopies, CountsDeliveries, Subscribe, SubscriptionSource};

struct Stream;

impl SubscriptionSource<ConnectedMemoryBroker> for Stream {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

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

impl CountsDeliveries<ConnectedMemoryBroker> for Stream {
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

fn main() {}
