use serde::{Deserialize, Serialize};

use ruststream::memory::prelude::*;

#[derive(Deserialize)]
struct Event {
    id: u32,
}

#[derive(Serialize, Outgoing)]
struct Note {
    id: u32,
}

trait Ports {
    type Note;
}

#[derive(OutSlot)]
struct Sent;

// The AsyncAPI document reads the schemas of a slot's messages, so the set is concrete.
#[subscriber("events")]
async fn on_event<P: Ports + Send + Sync + 'static>(
    event: &Event,
    Out(out): Out<impl Publisher, Sent, (Note, P::Note)>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn main() {}
