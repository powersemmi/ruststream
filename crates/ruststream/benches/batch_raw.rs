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
//! Consuming batches of 64 payloads that construct themselves (`Deserialized`): no codec runs,
//! and each element borrows its delivery's bytes. The baseline of the raw lane's slot and reply
//! forms (`batch_raw_out`, `batch_raw_reply`).

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Pending};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream::memory::prelude::*;

/// A payload as its bytes, borrowed from the delivery.
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

#[subscriber("orders")]
async fn consume(frames: &[Frame<'_>], ctx: &mut Context<'_, (), Latch>) -> HandlerOutcome {
    for frame in frames {
        black_box(frame.0.len());
        ctx.state().arrived();
    }
    HandlerOutcome::ack()
}

fn app(messages: usize) -> Pending {
    common::pending(messages, 0, |b| b.include(consume.batch(nonzero!(64))))
}

// One allocation per batch: the vector of the values the batch constructs, which borrow its
// deliveries and so cannot outlive it.
#[library_benchmark(config = common::config_per_batch(1, 64, 29))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = batch_raw; benchmarks = service);
main!(library_benchmark_groups = batch_raw);
