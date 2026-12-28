use serde::Deserialize;

use ruststream::memory::prelude::*;

#[derive(Deserialize)]
struct Event {
    id: u32,
}

#[derive(Deserialize)]
struct Meta<T> {
    tenant: T,
}

// The headers schema is read where the handler is declared, so the contract is concrete.
#[subscriber("events")]
async fn on_event<P: Send + Sync + 'static>(
    event: &Event,
    Headers(meta): Headers<Meta<P>>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn main() {}
