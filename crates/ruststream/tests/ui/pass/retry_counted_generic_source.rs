//! A service generic over its descriptor declares a cap: fixing the descriptor's copy path tells
//! the mount site what counts the deliveries, the broker itself or the header on a retry copy.

use std::future::ready;

use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker};
use ruststream::runtime::{
    AppInfo, Context, Handle, HandlerOutcome, IntoSource, RustStream, subscriber,
};
use ruststream::{
    AddressedCopies, Counted, CountsDeliveries, RedeliveryAddressed, SubscriptionSource, nonzero,
};
use serde::Deserialize;

use bare_queue::Orders;

#[path = "../../support/bare_queue.rs"]
mod bare_queue;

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

// The in-memory broker counts the deliveries of the descriptor.
fn counted_by_broker<S>(source: S) -> RustStream
where
    S: SubscriptionSource<ConnectedMemoryBroker, Copies = Counted<AddressedCopies>>
        + CountsDeliveries<ConnectedMemoryBroker>
        + RedeliveryAddressed<ConnectedMemoryBroker>
        + IntoSource<Source = S>
        + Clone
        + Send
        + Sync
        + 'static,
{
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber(source, Work).build())
            .max_attempts(nonzero!(3u32))
    })
}

// Nothing but the header on a retry copy counts, so the default publisher has to write it.
fn counted_by_header<S>(source: S) -> RustStream
where
    S: SubscriptionSource<ConnectedMemoryBroker, Copies = AddressedCopies>
        + RedeliveryAddressed<ConnectedMemoryBroker>
        + IntoSource<Source = S>
        + Clone
        + Send
        + Sync
        + 'static,
{
    RustStream::new(AppInfo::new("app", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber(source, Work).build())
            .max_attempts(nonzero!(3u32))
    })
}

fn main() {
    let _ = counted_by_broker(ruststream::memory::MemorySource::new("orders"));
    let _ = counted_by_header(Orders);
}
