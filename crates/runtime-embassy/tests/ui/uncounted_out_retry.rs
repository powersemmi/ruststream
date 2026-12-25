//! A cap whose retry copies leave through a publisher without headers, named at the mount site.

#[path = "../support/bare.rs"]
mod bare;

use bare::{BarePublish, Bus};
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, MountSteps, Mounts};
use ruststream::{Deserialized, nonzero, subscriber};

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[subscriber(LocalMemorySource::new("bus/jobs"))]
async fn on_job(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry_after(core::time::Duration::from_secs(5))
}

#[ruststream::app(runtime = embassy)]
fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_job)
            .max_attempts(nonzero!(3u32))
            .out_retry(BarePublish)
            .retry_capacity::<1>()
    })
}

fn main() {}
