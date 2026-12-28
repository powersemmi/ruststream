use ruststream::memory::prelude::*;

trait Ports: Send + Sync + 'static {
    type Event;
}

// The document reads the input's schema where the handler is declared, so the type is concrete.
#[subscriber("events")]
async fn on_event<P: Ports>(event: &P::Event) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn main() {}
