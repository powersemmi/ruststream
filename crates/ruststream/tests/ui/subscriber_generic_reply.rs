use serde::Deserialize;

use ruststream::memory::prelude::*;

#[derive(Deserialize)]
struct Event {
    id: u32,
}

trait Ports: Send + Sync + 'static {
    type Reply;
}

// The reply's schema is read where the handler is declared, so the type is concrete.
#[subscriber("events", reply("answers"))]
async fn on_event<P: Ports>(event: &Event) -> P::Reply {
    unimplemented!()
}

fn main() {}
