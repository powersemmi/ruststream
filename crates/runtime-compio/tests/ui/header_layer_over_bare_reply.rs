//! A header layer on the chain over a reply sent to a queue without headers.

#[path = "../support/bare.rs"]
mod bare;

use bare::{BarePublish, Bus, Trace};
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::compio::{AppInfo, RustStream};
use ruststream::{Deserialized, Outgoing, subscriber};
use serde::Serialize;

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[derive(Serialize, Outgoing)]
struct Receipt {
    bytes: usize,
}

#[subscriber(LocalMemorySource::new("jobs"), reply("receipts"))]
async fn answer(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

fn main() {
    let _app = RustStream::new(AppInfo::new("jobs", "0.1.0"))
        .publish_layer(Trace)
        .with_broker(Bus::new(), |b| b.include(answer).out_reply(BarePublish));
}
