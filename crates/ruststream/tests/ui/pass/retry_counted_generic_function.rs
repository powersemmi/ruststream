//! A service generic over its descriptor declares no cap, so nothing asks which modes of the
//! descriptor count: it takes one that answers and one that does not.

use std::future::ready;

use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker, MemoryError, MemorySubscriber};
use ruststream::runtime::{
    AppInfo, Context, Handle, HandlerOutcome, IntoSource, RustStream, subscriber,
};
use ruststream::{
    AddressedCopies, Counted, CountsDeliveries, RedeliveryAddress, RedeliveryAddressed, Subscribe,
    SubscriptionSource,
};
use serde::Deserialize;

#[derive(Deserialize, schemars::JsonSchema)]
struct Order {
    id: u32,
}

struct Work;

impl Handle<Order> for Work {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
        let _ = order.id;
        ready(Ok(()))
    }
}

#[derive(Clone)]
struct Silent;

#[derive(Clone)]
struct Answering;

macro_rules! counted_stream {
    ($stream:ident) => {
        impl SubscriptionSource<ConnectedMemoryBroker> for $stream {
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

        impl RedeliveryAddressed<ConnectedMemoryBroker> for $stream {
            async fn redelivery_address(
                &self,
                _connected: &ConnectedMemoryBroker,
            ) -> Result<RedeliveryAddress, MemoryError> {
                Ok(RedeliveryAddress::new("stream"))
            }
        }

        impl IntoSource for $stream {
            type Source = Self;

            fn into_source(self) -> Self {
                self
            }
        }
    };
}

counted_stream!(Silent);
counted_stream!(Answering);

impl CountsDeliveries<ConnectedMemoryBroker> for Answering {
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

fn service<S>(source: S) -> RustStream
where
    S: RedeliveryAddressed<ConnectedMemoryBroker>
        + IntoSource<Source = S>
        + Clone
        + Send
        + Sync
        + 'static,
{
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber(source, Work).build())
    })
}

fn main() {
    let _ = service(Silent);
    let _ = service(Answering);
}
