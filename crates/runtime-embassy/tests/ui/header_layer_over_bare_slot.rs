//! A header layer on the chain over an `Out` slot bound to a queue without headers.
#![allow(clippy::future_not_send)]

use bare::{BarePublish, Trace};
use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Out};
use ruststream::{Deserialized, OutSlot, Outgoing, Publisher, Serialized, subscriber};
#[path = "../support/bare.rs"]
mod bare;

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[derive(Outgoing, Serialized)]
#[outgoing(name = "bus/slot")]
struct Sent(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Sent)]
struct Forwarded;

#[subscriber(LocalMemorySource::new("bus/jobs"))]
async fn forward(job: &Job<'_>, Out(out): Out<impl Publisher, Forwarded>) -> HandlerOutcome {
    match out.message(&Sent(job.0.to_vec())).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[ruststream::app(runtime = embassy)]
fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace)
            .include(forward)
            .out(Forwarded, BarePublish)
    })
}

fn main() {}
