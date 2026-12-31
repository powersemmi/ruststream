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
use core::error::Error;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use bare::{BareBroker, BarePublish, Bus, ByNamePublish, Jobs};
use embassy_executor::Spawner;
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::{
    EmbeddedApp, HandlerOutcome, MountSteps, Mounts, Outgoing, PublishLayer, PublishNext,
    PublishPipeline,
};
use ruststream::{Deserialized, Publisher, nonzero, subscriber};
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

/// Writes a header on everything it wraps.
#[derive(Clone)]
struct Trace;

impl PublishLayer for Trace {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("trace", "on");
        next.run(out).await
    }
}

/// Dead letters that reached their queue.
static DEAD: AtomicU32 = AtomicU32::new(0);

/// Asks for every delivery again, so the cap sends it on.
#[subscriber(LocalMemorySource::new("bus/capped"))]
async fn on_capped(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("bare.dead"))]
async fn on_dead(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    DEAD.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("bare.jobs"))]
async fn on_bare(job: &Job<'_>) -> HandlerOutcome {
    outcome(job)
}

/// A header layer over copies and dead letters that go to names without headers.
#[ruststream::app(runtime = embassy)]
fn layered_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace)
            .include(on_dead)
            .include(on_bare)
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
            .include(on_capped)
            .max_attempts(nonzero!(2u32))
            .dead_letter("bare.dead")
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
    })
}

struct Stand {
    named: Bus,
    default: Bus,
    layered: Bus,
    done: Cell<bool>,
}

async fn check_copies(spawner: Spawner, stand: &'static Stand) {
    spawner.spawn(named_app::task(stand.named.clone()).expect("the app task is free"));
    spawner.spawn(default_app::task(BareBroker(stand.default.clone())).expect("the task is free"));
    spawner.spawn(layered_app::task(stand.layered.clone()).expect("the app task is free"));
    settle().await;

    // `w` takes the one record, so `i` finds the store full and leaves without one.
    publish(&stand.named, "bus/jobs", b"w").await;
    settle().await;
    publish(&stand.named, "bus/jobs", b"i").await;
    settle().await;
    publish(&stand.default, "bus/plain", b"d").await;
    settle().await;
    publish(&stand.layered, "bare.jobs", b"l").await;
    settle().await;
    publish(&stand.layered, "bus/capped", b"x").await;
    settle().await;
    let spilled = seen(b'i');
    advance(LATER).await;
    let kept = seen(b'w');
    let by_default = seen(b'd');
    let layered = seen(b'l');
    let dead = DEAD.load(Ordering::Relaxed);

    named_app::CONTROL.stop();
    default_app::CONTROL.stop();
    layered_app::CONTROL.stop();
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
    assert_eq!(
        layered, 2,
        "deliveries of the job whose copy a header layer wrapped"
    );
    passed("a retry copy leaves without the header of a publish layer");
    assert_eq!(
        dead, 1,
        "dead letters that arrived from under a header layer"
    );
    passed("a dead letter leaves without the header of a publish layer");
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
        layered: Bus::new(),
        done: Cell::new(false),
    });
    run(
        |spawner: Spawner| {
            spawner.spawn(drive(spawner, stand).expect("the driver task is free"));
        },
        || stand.done.get(),
    );
}
