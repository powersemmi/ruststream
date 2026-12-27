//! A header layer on the chain over kept retry copies sent through a default publisher without headers.
#![allow(clippy::future_not_send)]

use bare::{BareBroker, Jobs, Trace};
use ruststream::memory::local::LocalMemoryBroker;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, MountSteps, Mounts};
use ruststream::{Deserialized, subscriber};
#[path = "../support/bare.rs"]
mod bare;

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[subscriber(Jobs::new("bus/jobs"))]
async fn work(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry()
}

#[ruststream::app(runtime = embassy)]
fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(BareBroker(bus), |b| {
        b.publish_layer(Trace).include(work).retry_capacity::<1>()
    })
}

fn main() {}
