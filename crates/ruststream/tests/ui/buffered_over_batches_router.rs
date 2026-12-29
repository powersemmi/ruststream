use std::future::{Future, ready};

use ruststream::memory::MemoryBroker;
use ruststream::runtime::{
    AppInfo, Context, Handle, HandlerOutcome, Router, RustStream, SubscriberSettings, subscriber,
};
use ruststream::{Buffered, nonzero};
use serde::Deserialize;

#[derive(Deserialize, schemars::JsonSchema)]
struct Order {
    id: u32,
}

struct Store;

impl Handle<[Order]> for Store {
    fn handle(
        &self,
        orders: &[Order],
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), Vec<HandlerOutcome>>> {
        let _ = orders.iter().map(|order| order.id).count();
        ready(Ok(()))
    }
}

fn main() {
    // A name resolves to the memory subscription, which delivers batches of its own.
    let router = Router::<MemoryBroker>::new().include(
        subscriber("orders", Store)
            .batch(nonzero!(64))
            .map_source(Buffered::new)
            .build(),
    );
    let _app = RustStream::new(AppInfo::new("app", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(router));
}
