use std::marker::PhantomData;

use serde::Deserialize;

use ruststream::memory::prelude::*;

#[derive(Deserialize)]
struct Event {
    id: u32,
}

struct Sent<T>(PhantomData<T>);

// The mount site names a slot marker as a value, so the marker is concrete.
#[subscriber("events")]
async fn on_event<P: Send + Sync + 'static>(
    event: &Event,
    Out(out): Out<impl Publisher, Sent<P>>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn main() {}
