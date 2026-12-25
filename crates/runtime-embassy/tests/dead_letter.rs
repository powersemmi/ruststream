//! `max_attempts` and `dead_letter` on the embedded runner: a device service whose handler
//! always asks for a retry, until the cap sends the delivery to the dead-letter destination
//! through the mount's store.
//!
//! The driver task publishes on the local bus, moves embassy-time's mock clock and reads which
//! deliveries each handler saw.

// A thread-mode embassy task is never sent anywhere, and the app holds a bus that is not `Send`.
#![allow(clippy::future_not_send)]

mod support;

use core::cell::Cell;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use embassy_executor::Spawner;
use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
use ruststream::runtime::{
    ContextKind, EmbeddedApp, HandlerOutcome, MountSteps, Mounts, Outgoing, PublishTransform, Reads,
};
use ruststream::{Deserialized, nonzero, subscriber};
use static_cell::StaticCell;
use support::{advance, passed, publish, run, settle};

/// The wait the job `later` asks for, longer than anything else the app waits for.
const LATER: Duration = Duration::from_secs(60);

/// How long before the end of [`LATER`] the clock is read, to see the copy still waiting.
const EARLY: Duration = Duration::from_secs(1);

/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// A job as its bytes.
#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// Deliveries the job handler saw.
static TRIED: AtomicU32 = AtomicU32::new(0);

/// Deliveries the dead-letter handler saw.
static DEAD: AtomicU32 = AtomicU32::new(0);

/// Fails every delivery with a retry, which the job `later` asks for after [`LATER`].
#[subscriber(LocalMemorySource::new("bus/jobs"))]
async fn on_job(job: &Job<'_>) -> HandlerOutcome {
    TRIED.fetch_add(1, Ordering::Relaxed);
    if job.0 == b"later" {
        HandlerOutcome::retry_after(LATER)
    } else {
        HandlerOutcome::retry()
    }
}

/// Counts what reached the dead-letter destination.
#[subscriber(LocalMemorySource::new("bus/jobs.dead"))]
async fn on_dead(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    DEAD.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

/// A transform that rewrites the name of every copy it sees. It declares no naming right, so the
/// name it writes is not one a kept copy leaves under.
#[derive(Clone)]
struct Rename;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Rename {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.set_name("bus/elsewhere");
    }
}

#[ruststream::app(runtime = embassy)]
fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_dead)
            .include(on_job)
            .max_attempts(nonzero!(2u32))
            .dead_letter("bus/jobs.dead")
            .out_retry(LocalMemoryPublish)
            .transform(Rename)
            .retry_capacity::<1>()
    })
}

/// What the scenario keeps in statics.
struct Stand {
    bus: Bus,
    done: Cell<bool>,
}

async fn check_dead_letter(spawner: Spawner, stand: &'static Stand) {
    spawner.spawn(app::task(stand.bus.clone()).expect("the app task is free"));
    settle().await;

    publish(&stand.bus, "bus/jobs", b"a").await;
    settle().await;
    let at_cap = (TRIED.load(Ordering::Relaxed), DEAD.load(Ordering::Relaxed));
    advance(LATER).await;
    let after = (TRIED.load(Ordering::Relaxed), DEAD.load(Ordering::Relaxed));

    publish(&stand.bus, "bus/jobs", b"later").await;
    settle().await;
    advance(LATER.saturating_sub(EARLY)).await;
    let waiting = (TRIED.load(Ordering::Relaxed), DEAD.load(Ordering::Relaxed));
    advance(EARLY).await;
    let due = (TRIED.load(Ordering::Relaxed), DEAD.load(Ordering::Relaxed));

    app::CONTROL.stop();
    settle().await;

    assert_eq!(
        at_cap,
        (2, 1),
        "(tries, dead letters): the requeued second try spends the cap"
    );
    assert_eq!(
        after,
        (2, 1),
        "(tries, dead letters) a minute later: nothing comes back"
    );
    assert_eq!(
        waiting,
        (3, 1),
        "(tries, dead letters) just before the wait of `later` ends"
    );
    assert_eq!(
        due,
        (4, 2),
        "(tries, dead letters) once the wait ends: its copy arrives and spends the cap"
    );
    passed("max_attempts stops after the cap and sends the delivery to the dead letter");
}

#[embassy_executor::task]
async fn drive(spawner: Spawner, stand: &'static Stand) {
    check_dead_letter(spawner, stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        bus: Bus::new(),
        done: Cell::new(false),
    });
    run(
        |spawner: Spawner| {
            spawner.spawn(drive(spawner, stand).expect("the driver task is free"));
        },
        || stand.done.get(),
    );
}
