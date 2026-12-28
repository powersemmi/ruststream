// A handler generic over its adapters, with an `Out` slot and no policy named for it: the error
// says the slot is unbound.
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

#[derive(OutSlot)]
#[publishes(Order)]
struct Stored;

#[subscriber("orders")]
async fn on_order<P: Ports>(
    order: &Order,
    Out(out): Out<impl Publisher, Stored>,
) -> HandlerOutcome {
    if out.message(order).to(P::DEST).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(on_order::<Production>)
        });
}
