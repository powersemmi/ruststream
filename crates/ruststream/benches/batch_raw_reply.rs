// The harness macros generate the group module, its items and the paths between them, and a
// benchmark function takes its setup value by value because the harness owns the drop; the
// crate's lints are written for the library surface, not for generated benchmark scaffolding.
#![allow(
    missing_docs,
    unused_qualifications,
    unreachable_pub,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    // The harness's generated batch holds its measurement lock across the measured work on
    // purpose; releasing it earlier would end the measurement.
    clippy::significant_drop_tightening
)]
//! Consuming batches of 64 `Deserialized` payloads through a handler that answers every element,
//! to a transport that only reads the payload. Against `batch_raw`, the difference is the
//! replies; the reply form's adapter is the plain form's.

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Pending, SinkPublish};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream::memory::prelude::*;
use serde::Serialize;

/// A payload as its bytes, borrowed from the delivery.
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

/// The answer to one element.
#[derive(Debug, Serialize, Outgoing)]
#[outgoing(name = "lengths")]
struct Length {
    len: usize,
}

#[subscriber("orders", reply)]
async fn measure(frames: &[Frame<'_>], ctx: &mut Context<'_, (), Latch>) -> Vec<Length> {
    frames
        .iter()
        .map(|frame| {
            ctx.state().arrived();
            Length {
                len: black_box(frame.0.len()),
            }
        })
        .collect()
}

fn app(messages: usize) -> Pending {
    common::pending(messages, 0, |b| {
        b.include(measure.batch(nonzero!(64)))
            .out_reply(SinkPublish)
    })
}

// Two allocations per batch: the values vector of `batch_raw`, and the body's own vector of
// replies.
#[library_benchmark(config = common::config_per_batch(2, 64, 33))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = batch_raw_reply; benchmarks = service);
main!(library_benchmark_groups = batch_raw_reply);
