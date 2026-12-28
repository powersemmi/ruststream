//! What the test binaries of this crate share. Each drives embassy's executor from its own `main`
//! (`harness = false`): it moves the mock clock, lets the woken tasks run, and publishes the way a
//! service does.

// Every binary compiles this module and takes only what its scenarios need.
#![allow(dead_code)]

use core::time::Duration;

use embassy_executor::{Executor, Spawner};
use embassy_futures::yield_now;
use embassy_time::{Duration as Ticks, MockDriver};
use ruststream::memory::local::LocalMemoryBroker;
use ruststream::runtime::PublishExt;
use ruststream::{Broker, Outgoing, Serialized};
use static_cell::StaticCell;

/// Executor rounds the driver yields after each step. A round polls every task that was woken
/// before it began, and the longest chain a step starts (the timer wakes the subscription task,
/// which finishes the handler, settles and parks again) takes two; the rest is margin.
const SETTLE_ROUNDS: usize = 8;

/// Lets every task the last step woke run until it parks again.
pub(crate) async fn settle() {
    for _ in 0..SETTLE_ROUNDS {
        yield_now().await;
    }
}

/// Moves the mock clock by `by`, then lets what it woke run.
pub(crate) async fn advance(by: Duration) {
    MockDriver::get().advance(Ticks::try_from(by).expect("the step fits the clock"));
    settle().await;
}

/// Reports a check that passed, on the line a test harness would print.
pub(crate) fn passed(check: &str) {
    println!("test {check} ... ok");
}

/// A message body that leaves as the bytes it holds.
#[derive(Outgoing, Serialized)]
pub(crate) struct Payload(pub Vec<u8>);

/// Publishes `payload` to `subject` on `bus`.
pub(crate) async fn publish<const CAP: usize>(
    bus: &LocalMemoryBroker<CAP>,
    subject: &str,
    payload: &[u8],
) {
    let connected = bus.clone().connect().await.expect("the bus connects");
    connected
        .publisher()
        .message(&Payload(payload.to_vec()))
        .to(subject)
        .publish()
        .await
        .expect("the bus takes the message");
}

/// Runs embassy's executor, its first tasks spawned by `start`, until `done` answers `true`.
pub(crate) fn run(start: impl FnOnce(Spawner), done: impl FnMut() -> bool) {
    static EXECUTOR: StaticCell<Executor> = StaticCell::new();
    EXECUTOR.init(Executor::new()).run_until(start, done);
}
