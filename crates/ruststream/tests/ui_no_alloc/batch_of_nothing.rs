use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, SubscriberSettings};
use ruststream::{Deserialized, subscriber};

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[subscriber(LocalMemorySource::new("jobs"))]
async fn on_jobs(_jobs: &[Job<'_>]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

// A batch holds at least one message.
fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_jobs.batch::<0>()))
}

fn main() {}
