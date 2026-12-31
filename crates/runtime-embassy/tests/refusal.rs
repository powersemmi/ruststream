//! A cap that neither the broker nor a header on the retry copy counts is refused at startup,
//! where only a value knows it: the envelope a publisher picks by name, and the mode of a
//! subscription.
//!
//! The same registration in a mode the broker counts starts, and its cap holds. So does it in a
//! mode whose count starts over with each copy, where the header on the copy counts.

// A thread-mode embassy task is never sent anywhere, and the app holds a bus that is not `Send`.
#![allow(clippy::future_not_send)]

#[path = "support/bare.rs"]
mod bare;
mod support;

use core::cell::Cell;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use bare::{BarePublish, Bus, ByNameBroker, ByNamePublish, FRESH, Jobs, Mode, Moded, Uncounted};
use embassy_executor::Spawner;
use embassy_futures::select::{Either, select};
use ruststream::memory::local::{LocalMemoryPublish, LocalMemorySource};
use ruststream::runtime::{
    Control, EmbeddedApp, HandlerOutcome, MountSteps, Mounts, RunError, SubscriberSettings,
};
use ruststream::{AddressedCopies, Bare, Counted, Deserialized, nonzero, subscriber};
use static_cell::StaticCell;
use support::{advance, passed, publish, run, settle};

/// The wait every retry asks for.
const LATER: Duration = Duration::from_secs(60);

/// Deliveries of the queue the broker counts.
static COUNTED: AtomicU32 = AtomicU32::new(0);

/// Deliveries of the queue whose broker count starts over, and of its dead letter.
static RESTARTED: AtomicU32 = AtomicU32::new(0);
static RESTARTED_DEAD: AtomicU32 = AtomicU32::new(0);

/// Messages published to the queues of [`header_counts`], one counter each: the first one and the
/// copies, which a requeue of the bus's own is not.
static PUBLISHED: [AtomicU32; 3] = [const { AtomicU32::new(0) }; 3];

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

fn later(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry_after(LATER)
}

#[subscriber(Jobs::new("bare.jobs"))]
async fn on_by_default(job: &Job<'_>) -> HandlerOutcome {
    later(job)
}

#[subscriber(Jobs::new("bare.batches"))]
async fn on_batch_by_default(jobs: &[Job<'_>]) -> HandlerOutcome {
    later(&jobs[0])
}

#[subscriber(LocalMemorySource::new("bus/jobs"))]
async fn on_named(job: &Job<'_>) -> HandlerOutcome {
    later(job)
}

#[subscriber(LocalMemorySource::new("bus/batches"))]
async fn on_named_batch(jobs: &[Job<'_>]) -> HandlerOutcome {
    later(&jobs[0])
}

#[subscriber(Moded::<Counted<AddressedCopies>>::new("bus/fresh", Mode::Fresh))]
async fn on_fresh(job: &Job<'_>) -> HandlerOutcome {
    later(job)
}

#[subscriber(Moded::<Counted<Bare<AddressedCopies>>>::new("bus/bare-fresh", Mode::Fresh))]
async fn on_bare_fresh(job: &Job<'_>) -> HandlerOutcome {
    later(job)
}

#[subscriber(Moded::<Counted<AddressedCopies>>::new("bus/counted", Mode::Counting))]
async fn on_counted(job: &Job<'_>) -> HandlerOutcome {
    COUNTED.fetch_add(1, Ordering::Relaxed);
    later(job)
}

/// The bound stops a cap that never fires: an immediate retry would circle for good.
#[subscriber(Moded::<Counted<AddressedCopies>>::new("bus/restarting", Mode::Restarting))]
async fn on_restarting(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    if RESTARTED.fetch_add(1, Ordering::Relaxed) < 8 {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(LocalMemorySource::new("bus/restarting.dead"))]
async fn on_restarting_dead(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    RESTARTED_DEAD.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

fn restarting(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_restarting)
            .max_attempts(nonzero!(3u32))
            .dead_letter("bus/restarting.dead")
            .out_retry(LocalMemoryPublish)
            .retry_capacity::<1>()
            .include(on_restarting_dead)
    })
}

#[subscriber(Uncounted::new("bus/default"))]
async fn on_uncounted(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry()
}

#[subscriber(Uncounted::new("bus/default-batch"))]
async fn on_uncounted_batch(jobs: &[Job<'_>]) -> HandlerOutcome {
    let _ = jobs[0].0;
    HandlerOutcome::retry()
}

#[subscriber(Uncounted::new("bus/named-batch"))]
async fn on_uncounted_named_batch(jobs: &[Job<'_>]) -> HandlerOutcome {
    let _ = jobs[0].0;
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("bus/default"))]
async fn see_default(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    PUBLISHED[0].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("bus/default-batch"))]
async fn see_default_batch(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    PUBLISHED[1].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("bus/named-batch"))]
async fn see_named_batch(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    PUBLISHED[2].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

fn header_counts(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_uncounted)
            .max_attempts(nonzero!(3u32))
            .retry_capacity::<1>()
            .include(on_uncounted_batch.batch(nonzero!(1)))
            .max_attempts(nonzero!(3u32))
            .retry_capacity::<1>()
            .include(on_uncounted_named_batch.batch(nonzero!(1)))
            .max_attempts(nonzero!(3u32))
            .out_retry(LocalMemoryPublish)
            .retry_capacity::<1>()
            .include(see_default)
            .include(see_default_batch)
            .include(see_named_batch)
    })
}

fn by_default(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(ByNameBroker(bus), |b| {
        b.include(on_by_default)
            .max_attempts(nonzero!(3u32))
            .retry_capacity::<1>()
    })
}

fn batch_by_default(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(ByNameBroker(bus), |b| {
        b.include(on_batch_by_default.batch(nonzero!(2)))
            .max_attempts(nonzero!(3u32))
            .retry_capacity::<2>()
    })
}

fn named(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named)
            .max_attempts(nonzero!(3u32))
            .out_retry(ByNamePublish)
            .to("bare.later")
            .retry_capacity::<1>()
    })
}

fn named_batch(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named_batch.batch(nonzero!(2)))
            .max_attempts(nonzero!(3u32))
            .out_retry(ByNamePublish)
            .to("bare.later")
            .retry_capacity::<2>()
    })
}

fn fresh(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_fresh)
            .max_attempts(nonzero!(3u32))
            .out_retry(BarePublish)
            .retry_capacity::<1>()
    })
}

fn bare_fresh(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_bare_fresh)
            .max_attempts(nonzero!(3u32))
            .out_retry(LocalMemoryPublish)
            .retry_capacity::<1>()
    })
}

fn counted(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_counted)
            .max_attempts(nonzero!(3u32))
            .out_retry(BarePublish)
            .retry_capacity::<1>()
    })
}

struct Stand {
    refused: [Control; 6],
    counted: Control,
    counted_bus: Bus,
    restarting: Control,
    restarting_bus: Bus,
    header: Control,
    header_bus: Bus,
    done: Cell<bool>,
}

/// Why the app did not start, or `None` where it did.
async fn refusal(app: EmbeddedApp<impl Mounts>, control: &Control) -> Option<String> {
    match select(app.run(control), settle()).await {
        Either::First(Err(RunError::Subscribe { source, .. })) => Some(source.to_string()),
        Either::First(outcome) => panic!("the app stopped with {outcome:?}"),
        Either::Second(()) => None,
    }
}

/// What the refusal says after `nothing counts the attempts.`, before its last way out.
#[derive(Clone, Copy)]
enum Why<'a> {
    /// The source says nothing, and the publisher of the copies writes no headers at this
    /// destination.
    Publisher(&'a str),
    /// The source gives its reason.
    Told(&'a str),
}

/// Holds a refusal of `subscription` to its whole text. Without `alloc` the text goes to the log,
/// and the error carries the name of the step that refused.
fn assert_refused(outcome: Option<&str>, subscription: &str, why: Why<'_>) {
    let text = outcome.expect("the app is refused at startup");
    if cfg!(feature = "alloc") {
        let why = match why {
            Why::Publisher(destination) => format!(
                "The broker's count: this subscription does not declare that the broker counts \
                 its deliveries. The retry header: a retry copy to `{destination}` is sent \
                 without headers. Name a publisher that writes headers with `.out_retry(policy)` \
                 after the declaration, or remove the `.out_retry(..)` that names one without \
                 them. Or subscribe in a mode in which the broker counts the deliveries itself, \
                 if the subscription has one. Or, where the subscription reads the payload alone, \
                 read it in a format with headers, if the broker offers one; no publisher named \
                 with `.out_retry(..)` helps there. "
            ),
            Why::Told(reason) => format!("{reason}. "),
        };
        assert_eq!(
            text,
            format!(
                "subscription `{subscription}`: `max_attempts(3)` cannot be applied: nothing \
                 counts the attempts. {why}Or remove `.max_attempts(..)` and `.dead_letter(..)`: \
                 a dead letter needs the count as a cap does"
            ),
            "the refusal of `{subscription}`"
        );
    } else {
        assert!(text.contains("retry count"), "{text}");
    }
}

async fn check_refusals(stand: &'static Stand) {
    let [first, second, third, fourth, fifth, sixth] = &stand.refused;

    let outcome = refusal(by_default(Bus::new()), first).await;
    assert_refused(outcome.as_deref(), "bare.jobs", Why::Publisher("bare.jobs"));
    passed("a default publisher that drops headers by name is refused");

    let outcome = refusal(batch_by_default(Bus::new()), second).await;
    assert_refused(
        outcome.as_deref(),
        "bare.batches",
        Why::Publisher("bare.batches"),
    );
    passed("a batch registration is refused as a single one is");

    let outcome = refusal(named(Bus::new()), third).await;
    assert_refused(outcome.as_deref(), "bus/jobs", Why::Publisher("bare.later"));
    passed("a publisher named for the copies is asked about the name it sends to");

    let outcome = refusal(named_batch(Bus::new()), fourth).await;
    assert_refused(
        outcome.as_deref(),
        "bus/batches",
        Why::Publisher("bare.later"),
    );
    passed("a batch registration with a named publisher is refused");

    let outcome = refusal(fresh(Bus::new()), fifth).await;
    assert_refused(outcome.as_deref(), "bus/fresh", Why::Told(FRESH));
    passed("a mode that keeps no count is refused with its reason");

    let outcome = refusal(bare_fresh(Bus::new()), sixth).await;
    assert_refused(outcome.as_deref(), "bus/bare-fresh", Why::Told(FRESH));
    passed("headers on a copy do not count where the subscription never reads them");
}

/// The mode the broker counts starts under a publisher without headers, and the cap holds.
async fn check_counted(stand: &'static Stand) {
    let drive = async {
        settle().await;
        publish(&stand.counted_bus, "bus/counted", b"a").await;
        settle().await;
        for _ in 0..5 {
            advance(LATER).await;
        }
        COUNTED.load(Ordering::Relaxed)
    };
    let deliveries = match select(
        counted(stand.counted_bus.clone()).run(&stand.counted),
        drive,
    )
    .await
    {
        Either::First(outcome) => panic!("the app stopped with {outcome:?}"),
        Either::Second(deliveries) => deliveries,
    };
    assert_eq!(deliveries, 3, "deliveries under a cap of 3");
    passed("a cap the broker counts holds without headers");
}

/// The header counts where the broker's count starts over, so the cap holds.
async fn check_restarting(stand: &'static Stand) {
    let drive = async {
        settle().await;
        publish(&stand.restarting_bus, "bus/restarting", b"a").await;
        for _ in 0..8 {
            settle().await;
        }
        (
            RESTARTED.load(Ordering::Relaxed),
            RESTARTED_DEAD.load(Ordering::Relaxed),
        )
    };
    let seen = match select(
        restarting(stand.restarting_bus.clone()).run(&stand.restarting),
        drive,
    )
    .await
    {
        Either::First(outcome) => panic!("the app stopped with {outcome:?}"),
        Either::Second(seen) => seen,
    };
    assert_eq!(
        seen,
        (3, 1),
        "deliveries under a cap of 3, and dead letters"
    );
    passed("a cap holds on the header where the broker count starts over");
}

/// In a mode that keeps no count an immediate retry is a copy with the header advanced, whichever
/// way the registration reads and whichever publisher sends it.
async fn check_header_counts(stand: &'static Stand) {
    let drive = async {
        settle().await;
        for queue in ["bus/default", "bus/default-batch", "bus/named-batch"] {
            publish(&stand.header_bus, queue, b"a").await;
        }
        for _ in 0..8 {
            settle().await;
        }
    };
    match select(
        // Six registrations make a large future.
        Box::pin(header_counts(stand.header_bus.clone()).run(&stand.header)),
        drive,
    )
    .await
    {
        Either::First(outcome) => panic!("the app stopped with {outcome:?}"),
        Either::Second(()) => {}
    }
    assert_eq!(
        PUBLISHED
            .each_ref()
            .map(|seen| seen.load(Ordering::Relaxed)),
        [3; 3],
        "the first message and two copies under a cap of 3"
    );
    passed("a mode that keeps no count retries with copies on every kind of registration");
}

#[embassy_executor::task]
async fn drive(stand: &'static Stand) {
    check_counted(stand).await;
    check_restarting(stand).await;
    check_header_counts(stand).await;
    check_refusals(stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        refused: [const { Control::new() }; 6],
        counted: Control::new(),
        counted_bus: Bus::new(),
        restarting: Control::new(),
        restarting_bus: Bus::new(),
        header: Control::new(),
        header_bus: Bus::new(),
        done: Cell::new(false),
    });
    run(
        |spawner: Spawner| {
            spawner.spawn(drive(stand).expect("the driver task is free"));
        },
        || stand.done.get(),
    );
}
