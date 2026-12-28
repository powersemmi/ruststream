//! A kept copy that leaves into an envelope without headers is the payload alone, whether it
//! waited in a record or found the store full.
//!
//! The publishers below refuse a message with headers, so a copy that kept the retry count would
//! be lost and its job would never come back.

// A thread-mode embassy task is never sent anywhere, and the app holds a bus that is not `Send`.
#![allow(clippy::future_not_send)]

#[path = "support/bare.rs"]
mod bare;
mod support;

use core::cell::Cell;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use bare::{BareBroker, BarePublish, Bus, Jobs};
use embassy_executor::Spawner;
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, MountSteps, Mounts};
use ruststream::{Deserialized, subscriber};
use static_cell::StaticCell;
use support::{advance, passed, publish, run, settle};

/// The wait the first delivery of `w` and of `d` asks for.
const LATER: Duration = Duration::from_secs(60);

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// Deliveries of each job, by its first byte.
static SEEN: [AtomicU32; 256] = [const { AtomicU32::new(0) }; 256];

/// Deliveries of the job named `name` so far.
fn seen(name: u8) -> u32 {
    SEEN[usize::from(name)].load(Ordering::Relaxed)
}

/// Fails the first delivery of each job: `i` at once, any other after [`LATER`].
fn outcome(job: &Job<'_>) -> HandlerOutcome {
    let name = job.0[0];
    if SEEN[usize::from(name)].fetch_add(1, Ordering::Relaxed) > 0 {
        HandlerOutcome::ack()
    } else if name == b'i' {
        // A delay of nothing: the copy leaves at once, through the store.
        HandlerOutcome::retry_after(Duration::ZERO)
    } else {
        HandlerOutcome::retry_after(LATER)
    }
}

#[subscriber(LocalMemorySource::new("bus/jobs"))]
async fn on_named(job: &Job<'_>) -> HandlerOutcome {
    outcome(job)
}

#[subscriber(Jobs::new("bus/plain"))]
async fn on_default(job: &Job<'_>) -> HandlerOutcome {
    outcome(job)
}

/// The publisher named for the copies writes no headers.
#[ruststream::app(runtime = embassy)]
fn named_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named)
            .out_retry(BarePublish)
            .retry_capacity::<1>()
    })
}

/// The broker's default publisher writes no headers.
#[ruststream::app(runtime = embassy)]
fn default_app(bus: BareBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_default).retry_capacity::<1>())
}

struct Stand {
    named: Bus,
    default: Bus,
    done: Cell<bool>,
}

async fn check_copies(spawner: Spawner, stand: &'static Stand) {
    spawner.spawn(named_app::task(stand.named.clone()).expect("the app task is free"));
    spawner.spawn(default_app::task(BareBroker(stand.default.clone())).expect("the task is free"));
    settle().await;

    // `w` takes the one record, so `i` finds the store full and leaves without one.
    publish(&stand.named, "bus/jobs", b"w").await;
    settle().await;
    publish(&stand.named, "bus/jobs", b"i").await;
    settle().await;
    publish(&stand.default, "bus/plain", b"d").await;
    settle().await;
    let spilled = seen(b'i');
    advance(LATER).await;
    let kept = seen(b'w');
    let by_default = seen(b'd');

    named_app::CONTROL.stop();
    default_app::CONTROL.stop();
    settle().await;

    assert_eq!(
        spilled, 2,
        "deliveries of the job whose copy found the store full"
    );
    passed("a copy without a record leaves as the payload alone");
    assert_eq!(
        kept, 2,
        "deliveries of the job whose copy waited in a record"
    );
    passed("a kept copy leaves as the payload alone");
    assert_eq!(
        by_default, 2,
        "deliveries under a default publisher without headers"
    );
    passed("a copy through the default publisher leaves as the payload alone");
}

#[embassy_executor::task]
async fn drive(spawner: Spawner, stand: &'static Stand) {
    check_copies(spawner, stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        named: Bus::new(),
        default: Bus::new(),
        done: Cell::new(false),
    });
    run(
        |spawner: Spawner| {
            spawner.spawn(drive(spawner, stand).expect("the driver task is free"));
        },
        || stand.done.get(),
    );
}
