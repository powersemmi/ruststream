use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, SubscriberSettings};
use ruststream::{Deserialized, subscriber};

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[subscriber(LocalMemorySource::new("jobs"))]
async fn on_jobs(_jobs: &[Job<'_>]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

// The runtime's storage holds 16 messages of a batch.
fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_jobs.batch::<17>()))
}

fn main() {}
