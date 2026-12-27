//! A header layer on the chain over the reply of a router merged into it, sent to a queue without headers.
#![allow(clippy::future_not_send)]

use bare::{BarePublish, Trace};
use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, Mounts, Router};
use ruststream::{Deserialized, Outgoing, subscriber};
use serde::Serialize;
#[path = "../support/bare.rs"]
mod bare;

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[derive(Serialize, Outgoing)]
struct Receipt {
    bytes: usize,
}

#[subscriber(LocalMemorySource::new("bus/jobs"), reply("bus/receipts"))]
async fn answer(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

#[ruststream::app(runtime = embassy)]
fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace).merge(
            Router::local()
                .include(answer)
                .out_reply(BarePublish)
                .build(),
        )
    })
}

fn main() {}
