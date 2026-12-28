// The same with a handler generic over its adapters: the state cannot produce the part named for
// the parameter the mount site chose.
use std::convert::Infallible;
use std::marker::PhantomData;

use ruststream::memory::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

trait Ports: Send + Sync + 'static {}

struct Production;

impl Ports for Production {}

#[derive(Clone)]
struct Split<P: Ports>(PhantomData<fn() -> P>);

struct AppState;

#[subscriber("orders")]
async fn on_order<P: Ports>(order: &Order, State(_split): State<Split<P>>) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(AppState))
        .with_broker(MemoryBroker::new(), |b| b.include(on_order::<Production>));
}
