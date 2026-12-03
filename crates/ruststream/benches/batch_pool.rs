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
//! Consuming in batches of 64 through a pool of four workers: the loop fills a batch and hands it
//! to a free worker, which runs the handler and settles every delivery in it. The workers start
//! with the subscription, so a batch costs one hand-off rather than a task.

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Order, Pending};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream::memory::prelude::*;

#[subscriber("orders")]
async fn consume(orders: &[Order], ctx: &mut Context<'_, (), Latch>) -> HandlerOutcome {
    for order in orders {
        black_box((order.id, order.quantity));
        ctx.state().arrived();
    }
    HandlerOutcome::ack()
}

fn app(messages: usize) -> Pending {
    common::pending(messages, 0, |b| {
        b.include(consume.batch(nonzero!(64)).workers(nonzero!(4)))
    })
}

// #718 added one cold block: the loop's spare batch, where a failed fill's leftovers are dropped.
#[library_benchmark(config = common::config(0, 58))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = batch_pool; benchmarks = service);
main!(library_benchmark_groups = batch_pool);
