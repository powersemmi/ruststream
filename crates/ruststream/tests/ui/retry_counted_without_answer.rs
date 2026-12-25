//! A descriptor that declares `Counted<..>` answers which of its modes count before a cap mounts on
//! it, and so does a wrapper around one, which forwards the answer of what it wraps.

use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker, MemoryError, MemorySubscriber};
use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
use ruststream::{
    AddressedCopies, Counted, CountsDeliveries, RedeliveryAddress, RedeliveryAddressed, Subscribe,
    SubscriptionSource, nonzero, subscriber,
};
use serde::Deserialize;

#[derive(Deserialize, schemars::JsonSchema)]
struct Order {
    id: u32,
}

/// A stream that declares the broker counts, and says nothing about its modes.
#[derive(Clone)]
struct Stream;

impl SubscriptionSource<ConnectedMemoryBroker> for Stream {
    type Subscriber = MemorySubscriber;
    type Copies = Counted<AddressedCopies>;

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

/// A stream that answers.
#[derive(Clone)]
struct Answering;

impl SubscriptionSource<ConnectedMemoryBroker> for Answering {
    type Subscriber = MemorySubscriber;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        "answering"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "answering").await
    }
}

impl CountsDeliveries<ConnectedMemoryBroker> for Answering {
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Answering {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("answering"))
    }
}

/// A wrapper that forwards the copy path and the address, and forgets the answer.
#[derive(Clone)]
struct Traced<S>(S);

impl<S> Traced<S> {
    const fn new(inner: S) -> Self {
        Self(inner)
    }
}

impl<S: SubscriptionSource<ConnectedMemoryBroker>> SubscriptionSource<ConnectedMemoryBroker>
    for Traced<S>
{
    type Subscriber = S::Subscriber;
    type Copies = S::Copies;

    fn name(&self) -> &str {
        self.0.name()
    }

    fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<S::Subscriber, MemoryError>> {
        self.0.subscribe(connected)
    }
}

impl<S> RedeliveryAddressed<ConnectedMemoryBroker> for Traced<S>
where
    Self: SubscriptionSource<ConnectedMemoryBroker, Copies = Counted<AddressedCopies>>,
    S: RedeliveryAddressed<ConnectedMemoryBroker>,
{
    fn redelivery_address(
        &self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        self.0.redelivery_address(connected)
    }
}

#[subscriber(Stream {})]
async fn plain(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(Traced::<Answering>::new(Answering))]
async fn wrapped(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ =
        RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(plain).max_attempts(nonzero!(3u32))
        });
    let _ =
        RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(wrapped).dead_letter("orders.dead")
        });
}
