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

use bare::{
    BarePublish, Bus, ByNameBroker, ByNamePublish, FRESH, Jobs, Mode, Moded, Raw, Uncounted,
};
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

/// Deliveries of the payload-only queues, under each declaration of one attempt, and the dead
/// letters their publishers took.
static ONCE: [AtomicU32; 3] = [const { AtomicU32::new(0) }; 3];
static ONCE_DEAD: AtomicU32 = AtomicU32::new(0);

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

#[subscriber(Raw::new("bus/once-cap"))]
async fn on_once_cap(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    ONCE[0].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry()
}

#[subscriber(Raw::new("bus/once-dead"))]
async fn on_once_dead(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    ONCE[1].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry()
}

#[subscriber(Raw::new("bus/once-both"))]
async fn on_once_both(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    ONCE[2].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("bare.once.dead"))]
async fn see_once_dead(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    ONCE_DEAD.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

/// Every declaration that allows one attempt, on queues that read the payload alone. The lone dead
/// letter goes through a publisher type without headers.
fn once(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_once_cap)
            .max_attempts(nonzero!(1u32))
            .out_retry(ByNamePublish)
            .to("bare.once.dead")
            .retry_capacity::<1>()
            .include(on_once_dead)
            .dead_letter("bare.once.dead")
            .out_retry(BarePublish)
            .retry_capacity::<1>()
            .include(on_once_both)
            .max_attempts(nonzero!(1u32))
            .dead_letter("bare.once.dead")
            .out_retry(ByNamePublish)
            .to("bare.once.dead")
            .retry_capacity::<1>()
            .include(see_once_dead)
    })
}

#[subscriber(Raw::new("bus/twice"))]
async fn on_twice(job: &Job<'_>) -> HandlerOutcome {
    later(job)
}

fn twice(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_twice)
            .max_attempts(nonzero!(2u32))
            .out_retry(LocalMemoryPublish)
            .retry_capacity::<1>()
    })
}

struct Stand {
    once: Control,
    once_bus: Bus,
    twice: Control,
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
    /// The source says nothing, and its subscription reads the payload alone.
    PayloadAlone,
}

/// Holds a refusal of a cap on `subscription` to its whole text. Without `alloc` the text goes to
/// the log, and the error carries the name of the step that refused.
fn assert_refused(outcome: Option<&str>, subscription: &str, cap: u32, why: Why<'_>) {
    const UNEXPLAINED: &str = "The broker's count: this subscription does not declare that the \
                               broker counts its deliveries. The retry header: ";
    let text = outcome.expect("the app is refused at startup");
    if cfg!(feature = "alloc") {
        let why = match why {
            Why::Publisher(destination) => format!(
                "{UNEXPLAINED}a retry copy to `{destination}` is sent without headers. Name a \
                 publisher that writes headers with `.out_retry(policy)` after the declaration, \
                 remove the `.out_retry(..)` that names one without them, or subscribe in a mode \
                 in which the broker counts the deliveries itself, if the subscription has one. "
            ),
            Why::PayloadAlone => format!(
                "{UNEXPLAINED}this subscription reads the payload alone, so a count on a copy \
                 never comes back to it. Subscribe in a mode in which the broker counts the \
                 deliveries itself, if the subscription has one, or read it in a format with \
                 headers, if the broker offers one; no publisher named with `.out_retry(..)` \
                 helps here. "
            ),
            Why::Told(reason) => format!("{reason}. "),
        };
        assert_eq!(
            text,
            format!(
                "subscription `{subscription}`: `max_attempts({cap})` cannot be applied: nothing \
                 counts the attempts. {why}Or declare `max_attempts(1)`, which ends a message at \
                 its first failure and needs no count, or remove `.max_attempts(..)`"
            ),
            "the refusal of `{subscription}`"
        );
    } else {
        assert!(text.contains("retry count"), "{text}");
    }
}

/// One attempt needs no count: each declaration starts and ends the message at its first failure.
async fn check_one_attempt(stand: &'static Stand) {
    let drive = async {
        settle().await;
        for queue in ["bus/once-cap", "bus/once-dead", "bus/once-both"] {
            publish(&stand.once_bus, queue, b"a").await;
        }
        for _ in 0..8 {
            settle().await;
        }
    };
    match select(
        Box::pin(once(stand.once_bus.clone()).run(&stand.once)),
        drive,
    )
    .await
    {
        Either::First(outcome) => panic!("the app stopped with {outcome:?}"),
        Either::Second(()) => {}
    }
    assert_eq!(
        ONCE.each_ref().map(|seen| seen.load(Ordering::Relaxed)),
        [1; 3],
        "each message once"
    );
    assert_eq!(ONCE_DEAD.load(Ordering::Relaxed), 2, "dead letters");
    passed("one attempt needs no count");
}

async fn check_refusals(stand: &'static Stand) {
    let [first, second, third, fourth, fifth, sixth] = &stand.refused;

    let outcome = refusal(by_default(Bus::new()), first).await;
    assert_refused(
        outcome.as_deref(),
        "bare.jobs",
        3,
        Why::Publisher("bare.jobs"),
    );
    passed("a default publisher that drops headers by name is refused");

    let outcome = refusal(batch_by_default(Bus::new()), second).await;
    assert_refused(
        outcome.as_deref(),
        "bare.batches",
        3,
        Why::Publisher("bare.batches"),
    );
    passed("a batch registration is refused as a single one is");

    let outcome = refusal(named(Bus::new()), third).await;
    assert_refused(
        outcome.as_deref(),
        "bus/jobs",
        3,
        Why::Publisher("bare.later"),
    );
    passed("a publisher named for the copies is asked about the name it sends to");

    let outcome = refusal(named_batch(Bus::new()), fourth).await;
    assert_refused(
        outcome.as_deref(),
        "bus/batches",
        3,
        Why::Publisher("bare.later"),
    );
    passed("a batch registration with a named publisher is refused");

    let outcome = refusal(fresh(Bus::new()), fifth).await;
    assert_refused(outcome.as_deref(), "bus/fresh", 3, Why::Told(FRESH));
    passed("a mode that keeps no count is refused with its reason");

    let outcome = refusal(bare_fresh(Bus::new()), sixth).await;
    assert_refused(outcome.as_deref(), "bus/bare-fresh", 3, Why::Told(FRESH));
    passed("headers on a copy do not count where the subscription never reads them");

    let outcome = refusal(twice(Bus::new()), &stand.twice).await;
    assert_refused(outcome.as_deref(), "bus/twice", 2, Why::PayloadAlone);
    passed("a second attempt is refused where the subscription reads the payload alone");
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
    check_one_attempt(stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        once: Control::new(),
        once_bus: Bus::new(),
        twice: Control::new(),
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
