// A handler asks for a part of the app state that the state cannot produce: the error names the
// missing part and points at the mount, where the state prints as `_`.
use std::convert::Infallible;

use ruststream::memory::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

#[derive(Clone)]
struct Db;

struct AppState;

#[subscriber("orders")]
async fn on_order(order: &Order, State(_db): State<Db>) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(AppState))
        .with_broker(MemoryBroker::new(), |b| b.include(on_order));
}
