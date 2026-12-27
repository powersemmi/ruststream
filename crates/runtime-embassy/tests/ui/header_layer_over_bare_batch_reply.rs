//! A header layer on the chain over batch replies sent to a queue without headers.
#![allow(clippy::future_not_send)]

use bare::{BarePublish, Trace};
use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, Mounts, SubscriberSettings};
use ruststream::{Deserialized, Outgoing, nonzero, subscriber};
use serde::Serialize;
#[path = "../support/bare.rs"]
mod bare;

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[derive(Serialize, Outgoing)]
#[outgoing(name = "bus/receipts")]
struct Receipt {
    bytes: usize,
}

#[subscriber(LocalMemorySource::new("bus/jobs"), reply)]
async fn answer(jobs: &[Job<'_>]) -> Vec<Receipt> {
    jobs.iter()
        .map(|job| Receipt { bytes: job.0.len() })
        .collect()
}

#[ruststream::app(runtime = embassy)]
fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace)
            .include(answer.batch(nonzero!(4)))
            .out_reply(BarePublish)
    })
}

fn main() {}
