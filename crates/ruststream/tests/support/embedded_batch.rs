//! What the batch scenarios of the embedded harness share: a thread with room for the settling, and
//! a gate message that holds a handler until the messages behind it form one batch.
//!
//! The file is included by the test that names it.
// A suite uses the part of this module it needs.
#![allow(dead_code)]

use std::error::Error;
use std::iter::once;
use std::thread;
use std::time::Duration;

use futures::executor::block_on;
use ruststream::testing::embedded::TestApp;

/// The stack a batch scenario is held to: the build without optimisation lays every frame of the
/// settling out in full.
pub(crate) const STACK: usize = 8 * 1024 * 1024;

/// Runs a scenario on a thread of the stack [`STACK`].
pub(crate) fn on_big_stack(
    scenario: impl AsyncFnOnce() -> Result<(), Box<dyn Error>> + Send + 'static,
) -> Result<(), Box<dyn Error>> {
    on_stack(STACK, scenario)
}

/// Runs a scenario on a thread of `stack` bytes.
pub(crate) fn on_stack(
    stack: usize,
    scenario: impl AsyncFnOnce() -> Result<(), Box<dyn Error>> + Send + 'static,
) -> Result<(), Box<dyn Error>> {
    thread::Builder::new()
        .stack_size(stack)
        .spawn(move || block_on(scenario()).map_err(|err| err.to_string()))?
        .join()
        .map_err(|_| "the batch scenario panicked")??;
    Ok(())
}

/// Holds a handler for a second of the mock clock where its batch carries the gate.
pub(crate) async fn hold_if(gate: bool) {
    if gate {
        embassy_time::Timer::after(embassy_time::Duration::from_secs(1)).await;
    }
}

/// Publishes `gate`, then `batch` behind it, and lets the gate open: the messages behind it arrive
/// as one batch.
pub(crate) async fn publish_gated<Body, const N: usize>(
    tb: &TestApp,
    gate: Body,
    batch: [Body; N],
    publish: impl AsyncFn(Body) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    for body in once(gate).chain(batch) {
        publish(body).await?;
    }
    tb.advance(Duration::from_secs(1)).await?;
    Ok(())
}
