//! A service generic over its descriptor declares a cap: fixing the descriptor's copy path tells
//! the mount site that the retry count rides the copy.

use std::future::ready;

use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker};
use ruststream::runtime::{
    AppInfo, Context, Handle, HandlerOutcome, IntoSource, RustStream, subscriber,
};
use ruststream::{AddressedCopies, RedeliveryAddressed, SubscriptionSource, nonzero};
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

fn service<S>(source: S) -> RustStream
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
    let _ = service(ruststream::memory::MemorySource::new("orders"));
}
