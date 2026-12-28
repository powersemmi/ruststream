// A generic handler is named by its own parameters alone: an argument for its slot or its state
// is one too many.
use ruststream::memory::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

trait Ports: Send + Sync + 'static {}

struct Production;

impl Ports for Production {}

#[subscriber("orders")]
async fn accept<P: Ports>(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(accept::<Production, _>));
}
