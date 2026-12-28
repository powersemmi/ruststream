// A handler generic over its adapters that reads the state, publishes through a slot and holds an
// `Rc` across an await is refused by the multi-thread runner, where it is mounted.
use std::convert::Infallible;
use std::rc::Rc;

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Outgoing)]
struct Order {
    id: u32,
}

trait Ports: Send + Sync + 'static {
    const DEST: &'static str;
}

struct Production;

impl Ports for Production {
    const DEST: &'static str = "stored";
}

#[derive(Clone)]
struct Db;

struct AppState;

impl FromRef<AppState> for Db {
    fn from_ref(_: &AppState) -> Db {
        Db
    }
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Stored;

#[subscriber("orders")]
async fn on_order<P: Ports>(
    order: &Order,
    State(_db): State<Db>,
    Out(out): Out<impl Publisher, Stored>,
) -> HandlerOutcome {
    let held = Rc::new(order.id);
    if out.message(order).to(P::DEST).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    let _ = held;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(AppState))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(on_order::<Production>).out(Stored, Publish)
        });
}
