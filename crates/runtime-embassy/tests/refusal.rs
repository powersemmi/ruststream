//! A cap that neither the broker nor a header on the retry copy counts is refused at startup,
//! where only a value knows it: the envelope a publisher picks by name, and the mode of a
//! subscription. A header layer over a destination without headers by name (a reply, a retry
//! copy, a dead letter, a slot) is left out of it instead, and startup warns.
//!
//! The same registration in a mode the broker counts starts, and its cap holds. So does it in a
//! mode whose count starts over with each copy, where the header on the copy counts.

// A thread-mode embassy task is never sent anywhere, and the app holds a bus that is not `Send`.
#![allow(clippy::future_not_send)]

#[path = "support/bare.rs"]
mod bare;
mod support;

#[cfg(feature = "alloc")]
use core::array;
use core::cell::Cell;
#[cfg(feature = "alloc")]
use core::sync::atomic::AtomicBool;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;
#[cfg(feature = "alloc")]
use log::{Level, LevelFilter, Log, Metadata, Record};
#[cfg(feature = "alloc")]
use ruststream::diagnostics::LogLogger;
#[cfg(feature = "alloc")]
use std::mem;
#[cfg(feature = "alloc")]
use std::sync::Mutex;

#[cfg(feature = "alloc")]
use bare::Trace;
use bare::{
    BarePublish, Bus, ByNameBroker, ByNamePublish, FRESH, Jobs, Mode, Moded, Raw, Uncounted,
};
#[cfg(feature = "alloc")]
use core::pin::Pin;
use embassy_executor::Spawner;
use embassy_futures::select::{Either, select};
#[cfg(feature = "alloc")]
use ruststream::memory::local::{ConnectedLocalMemoryBroker, LocalMemoryPublisher};
use ruststream::memory::local::{LocalMemoryPublish, LocalMemorySource};
#[cfg(feature = "alloc")]
use ruststream::runtime::Outgoing as Published;
#[cfg(feature = "alloc")]
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, BoxError, Out, PublishDynLayer,
    PublishDynNext, PublishDynStack, PublishLayer, PublishPipeline, Router,
};
use ruststream::runtime::{
    Control, EmbeddedApp, HandlerOutcome, MountSteps, Mounts, RunError, SubscriberSettings,
};
use ruststream::{AddressedCopies, Bare, Counted, Deserialized, subscriber};
#[cfg(feature = "alloc")]
use ruststream::{FromFramework, OutgoingFor, PairError, PublishOutcome, PublishPolicy};
#[cfg(feature = "alloc")]
use ruststream::{OutSlot, Outgoing, Publisher, Serialized};
#[cfg(feature = "alloc")]
use serde::Serialize;
use static_cell::StaticCell;
#[cfg(feature = "alloc")]
use std::sync::Arc;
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
            .max_attempts(3)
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

/// A message whose declared destination has no headers.
#[cfg(feature = "alloc")]
#[derive(Outgoing, Serialized)]
#[outgoing(name = "bare.sent")]
struct ToBare(Vec<u8>);

/// A message whose declared destination has headers.
#[cfg(feature = "alloc")]
#[derive(Outgoing, Serialized)]
#[outgoing(name = "bus/sent")]
struct ToHeaded(Vec<u8>);

#[cfg(feature = "alloc")]
#[derive(OutSlot)]
#[publishes(ToBare)]
struct Barred;

#[cfg(feature = "alloc")]
#[derive(OutSlot)]
#[publishes(ToHeaded)]
struct Headed;

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/to-bare"))]
async fn send_bare(job: &Job<'_>, Out(out): Out<impl Publisher, Barred>) -> HandlerOutcome {
    match out.message(&ToBare(job.0.to_vec())).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/to-headed"))]
async fn send_headed(job: &Job<'_>, Out(out): Out<impl Publisher, Headed>) -> HandlerOutcome {
    match out.message(&ToHeaded(job.0.to_vec())).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// A reply whose declared destination has no headers by name.
#[cfg(feature = "alloc")]
#[derive(Serialize, Outgoing)]
#[outgoing(name = "bare.replies")]
struct ByNameReply {
    id: u8,
}

/// A reply whose declared destination has headers.
#[cfg(feature = "alloc")]
#[derive(Serialize, Outgoing)]
#[outgoing(name = "bus/replies")]
struct HeadedReply {
    id: u8,
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/ask"), reply)]
async fn answer(job: &Job<'_>) -> ByNameReply {
    ByNameReply { id: job.0[0] }
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/ask-batch"), reply)]
async fn answer_batch(jobs: &[Job<'_>]) -> Vec<ByNameReply> {
    jobs.iter()
        .map(|job| ByNameReply { id: job.0[0] })
        .collect()
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/ask-headed"), reply)]
async fn answer_headed(job: &Job<'_>) -> HeadedReply {
    HeadedReply { id: job.0[0] }
}

/// A layer of a list built at run time that needs headers.
#[cfg(feature = "alloc")]
struct Listed;

#[cfg(feature = "alloc")]
impl PublishDynLayer for Listed {
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Published<'_>,
        next: PublishDynNext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), BoxError>> + 'a>> {
        next.run(out)
    }
}

/// A layer that writes no header.
#[cfg(feature = "alloc")]
#[derive(Clone)]
struct Frame;

#[cfg(feature = "alloc")]
impl BarePublishLayer for Frame {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        next.run(out).await
    }
}

#[cfg(feature = "alloc")]
fn listed() -> PublishDynStack {
    let layer: Arc<dyn PublishDynLayer> = Arc::new(Listed);
    PublishDynStack::new([layer])
}

/// A reply through a router of its own, under `layer`.
#[cfg(feature = "alloc")]
macro_rules! routed_reply {
    ($name:ident, $layer:expr, $handler:expr, $policy:expr) => {
        fn $name(bus: Bus) -> EmbeddedApp<impl Mounts> {
            EmbeddedApp::new().with_broker(bus, |b| {
                b.merge(
                    Router::local()
                        .publish_layer($layer)
                        .include($handler)
                        .out_reply($policy)
                        .include(see_default),
                )
            })
        }
    };
}

#[cfg(feature = "alloc")]
routed_reply!(reply_by_name, Trace, answer, ByNamePublish);
#[cfg(feature = "alloc")]
routed_reply!(
    batch_reply_by_name,
    Trace,
    answer_batch.batch(2),
    ByNamePublish
);
#[cfg(feature = "alloc")]
routed_reply!(headed_reply, Trace, answer_headed, ByNamePublish);
#[cfg(feature = "alloc")]
routed_reply!(bare_layer_reply, Frame, answer, ByNamePublish);
#[cfg(feature = "alloc")]
routed_reply!(listed_bare_reply, listed(), answer, BarePublish);
#[cfg(feature = "alloc")]
routed_reply!(
    empty_list_bare_reply,
    PublishDynStack::new([]),
    answer,
    BarePublish
);

/// Kept copies to the address the default publisher of [`ByNameBroker`] sends to.
#[cfg(feature = "alloc")]
fn copies_by_default<L>(bus: Bus, layer: L) -> EmbeddedApp<impl Mounts>
where
    L: PublishLayer + Clone + 'static,
{
    EmbeddedApp::new().with_broker(ByNameBroker(bus), |b| {
        b.publish_layer(layer)
            .include(on_by_default)
            .retry_capacity::<1>()
    })
}

/// No store, so no copy.
#[cfg(feature = "alloc")]
fn no_copies(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(ByNameBroker(bus), |b| {
        b.publish_layer(Trace).include(on_by_default)
    })
}

#[cfg(feature = "alloc")]
fn batch_copies_named<L>(bus: Bus, layer: L) -> EmbeddedApp<impl Mounts>
where
    L: PublishLayer + Clone + 'static,
{
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(layer)
            .include(on_named_batch.batch(2))
            .out_retry(ByNamePublish)
            .to("bare.later")
            .retry_capacity::<2>()
    })
}

#[cfg(feature = "alloc")]
fn dead_letter_by_name<L>(bus: Bus, layer: L) -> EmbeddedApp<impl Mounts>
where
    L: PublishLayer + Clone + 'static,
{
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(layer)
            .include(on_named)
            .dead_letter("bare.dead")
            .out_retry(ByNamePublish)
            .to("bus/later")
            .retry_capacity::<1>()
    })
}

#[cfg(feature = "alloc")]
fn slot_in_a_router(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.merge(
            Router::local()
                .publish_layer(Trace)
                .include(send_bare)
                .out(Barred, ByNamePublish)
                .include(see_default),
        )
    })
}

/// What startup warned of, as the logger took it.
#[cfg(feature = "alloc")]
struct Warned(Mutex<Vec<String>>);

#[cfg(feature = "alloc")]
impl Log for Warned {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Warn
    }

    fn log(&self, record: &Record<'_>) {
        if matches!(
            record.target(),
            "ruststream::lifecycle" | "ruststream::dispatch"
        ) {
            let mut lines = self.0.lock().expect("the log");
            lines.push(record.args().to_string());
        }
    }

    fn flush(&self) {}
}

#[cfg(feature = "alloc")]
static WARNED: Warned = Warned(Mutex::new(Vec::new()));

/// The startup lines about layers left out since the last call.
#[cfg(feature = "alloc")]
fn left_out() -> Vec<String> {
    let mut lines = mem::take(&mut *WARNED.0.lock().expect("the log"));
    lines.retain(|line| line.contains("should be a `BarePublishLayer`"));
    lines
}

/// Holds the one warning of an app that started to the position and destination it names.
#[cfg(feature = "alloc")]
fn assert_left_out(
    outcome: Option<&str>,
    subscription: &str,
    layer: &str,
    publishes: &str,
    destination: &str,
) {
    assert_eq!(outcome, None, "the app starts");
    let lines = left_out();
    assert_eq!(lines.len(), 1, "{lines:?}");
    for field in [
        format!("layer={layer} "),
        format!("subscription={subscription} "),
        format!("publishes={publishes}"),
        format!("destination={destination}"),
    ] {
        assert!(lines[0].contains(&field), "{field}: {lines:?}");
    }
}

/// A header layer over a position of a local chain whose destination has no headers.
#[cfg(feature = "alloc")]
async fn check_layers(stand: &'static Stand) {
    let mut controls = stand.layers.iter();
    let mut next = || controls.next().expect("a control per app");

    let outcome = Box::pin(refusal(reply_by_name(Bus::new()), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/ask",
        "Trace",
        "its replies",
        "bare.replies",
    );
    passed("a header layer is left out of a reply without headers by name");

    let outcome = Box::pin(refusal(batch_reply_by_name(Bus::new()), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/ask-batch",
        "Trace",
        "its replies",
        "bare.replies",
    );
    passed("a batch reply leaves without it as a single one does");

    let outcome = Box::pin(refusal(listed_bare_reply(Bus::new()), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/ask",
        "Listed",
        "its replies",
        "bare.replies",
    );
    passed("a listed header layer is left out of a queue without headers");

    let outcome = Box::pin(refusal(copies_by_default(Bus::new(), Trace), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bare.jobs",
        "Trace",
        "its retry copies",
        "bare.jobs",
    );
    passed("a header layer is left out of retry copies without headers");

    let outcome = Box::pin(refusal(batch_copies_named(Bus::new(), Trace), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/batches",
        "Trace",
        "its retry copies",
        "bare.later",
    );
    passed("a batch registration's copies leave without it as a single one's do");

    let outcome = Box::pin(refusal(dead_letter_by_name(Bus::new(), Trace), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/jobs",
        "Trace",
        "its dead letters",
        "bare.dead",
    );
    passed("a header layer is left out of a dead letter without headers");

    let outcome = Box::pin(refusal(slot_in_a_router(Bus::new()), next())).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/to-bare",
        "Trace",
        "its slot `Barred`",
        "bare.sent",
    );
    passed("a header layer is left out of a router's slot without headers");

    let outcome = Box::pin(refusal(bare_layer_reply(Bus::new()), next())).await;
    assert_eq!(outcome, None, "a bare layer over a reply");
    let outcome = Box::pin(refusal(headed_reply(Bus::new()), next())).await;
    assert_eq!(outcome, None, "a reply with headers is not refused");
    let outcome = Box::pin(refusal(empty_list_bare_reply(Bus::new()), next())).await;
    assert_eq!(outcome, None, "a list with no layer asks nothing");
    let outcome = Box::pin(refusal(copies_by_default(Bus::new(), Frame), next())).await;
    assert_eq!(outcome, None, "a bare layer over copies");
    let outcome = Box::pin(refusal(batch_copies_named(Bus::new(), Frame), next())).await;
    assert_eq!(outcome, None, "a bare layer over a batch's copies");
    let outcome = Box::pin(refusal(dead_letter_by_name(Bus::new(), Frame), next())).await;
    assert_eq!(outcome, None, "a bare layer over a dead letter");
    let outcome = Box::pin(refusal(no_copies(Bus::new()), next())).await;
    assert_eq!(outcome, None, "without a store there is no copy to refuse");
    assert_eq!(
        left_out(),
        Vec::<String>::new(),
        "nothing is left out of these apps"
    );
    passed("layers that write no header, and positions that have headers, start");
}

#[cfg(feature = "alloc")]
fn slot_without_headers(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace)
            .include(send_bare)
            .out(Barred, ByNamePublish)
    })
}

#[cfg(feature = "alloc")]
fn slot_with_headers(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace)
            .include(send_headed)
            .out(Headed, ByNamePublish)
    })
}

fn header_counts(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_uncounted)
            .max_attempts(3)
            .retry_capacity::<1>()
            .include(on_uncounted_batch.batch(1))
            .max_attempts(3)
            .retry_capacity::<1>()
            .include(on_uncounted_named_batch.batch(1))
            .max_attempts(3)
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
            .max_attempts(3)
            .retry_capacity::<1>()
    })
}

fn batch_by_default(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(ByNameBroker(bus), |b| {
        b.include(on_batch_by_default.batch(2))
            .max_attempts(3)
            .retry_capacity::<2>()
    })
}

fn named(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named)
            .max_attempts(3)
            .out_retry(ByNamePublish)
            .to("bare.later")
            .retry_capacity::<1>()
    })
}

fn named_batch(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named_batch.batch(2))
            .max_attempts(3)
            .out_retry(ByNamePublish)
            .to("bare.later")
            .retry_capacity::<2>()
    })
}

/// A batch of nothing and a message delivered no times.
#[cfg(feature = "alloc")]
fn no_batch(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named_batch.batch(0)).retry_capacity::<1>()
    })
}

#[cfg(feature = "alloc")]
fn no_delivery(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_named).max_attempts(0).retry_capacity::<1>()
    })
}

#[cfg(feature = "alloc")]
async fn check_zero_counts(stand: &'static Stand) {
    let [first, second] = &stand.zeros;

    let outcome = refusal(no_batch(Bus::new()), first).await;
    assert_eq!(
        outcome.as_deref(),
        Some(
            "subscription `bus/batches`: `batch(0)` cannot be applied: a batch holds at least \
             one message"
        ),
        "the refusal of the batch"
    );
    passed("a batch of nothing is refused");

    let outcome = refusal(no_delivery(Bus::new()), second).await;
    assert_eq!(
        outcome.as_deref(),
        Some(
            "subscription `bus/jobs`: `max_attempts(0)` cannot be applied: a message is \
             delivered at least once; write 1 to deliver it once and no more"
        ),
        "the refusal of the cap"
    );
    passed("a message delivered no times is refused");
}

fn fresh(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_fresh)
            .max_attempts(3)
            .out_retry(BarePublish)
            .retry_capacity::<1>()
    })
}

fn bare_fresh(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_bare_fresh)
            .max_attempts(3)
            .out_retry(LocalMemoryPublish)
            .retry_capacity::<1>()
    })
}

fn counted(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_counted)
            .max_attempts(3)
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
            .max_attempts(1)
            .out_retry(ByNamePublish)
            .to("bare.once.dead")
            .retry_capacity::<1>()
            .include(on_once_dead)
            .dead_letter("bare.once.dead")
            .out_retry(BarePublish)
            .retry_capacity::<1>()
            .include(on_once_both)
            .max_attempts(1)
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
            .max_attempts(2)
            .out_retry(LocalMemoryPublish)
            .retry_capacity::<1>()
    })
}

struct Stand {
    once: Control,
    once_bus: Bus,
    twice: Control,
    refused: [Control; 6],
    #[cfg(feature = "alloc")]
    zeros: [Control; 2],
    #[cfg(feature = "alloc")]
    slots: [Control; 2],
    #[cfg(feature = "alloc")]
    layers: [Control; 14],
    #[cfg(feature = "alloc")]
    told: [Control; 6],
    #[cfg(feature = "alloc")]
    told_buses: [Bus; 6],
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
    // The framework writes to the logger an app selects.
    #[cfg(feature = "alloc")]
    let app = app.logger(LogLogger);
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

/// A header layer over a slot is judged by the name the slot's dictionary declares.
#[cfg(feature = "alloc")]
async fn check_slots(stand: &'static Stand) {
    let [bare, headed] = &stand.slots;
    let outcome = refusal(slot_without_headers(Bus::new()), bare).await;
    assert_left_out(
        outcome.as_deref(),
        "bus/to-bare",
        "Trace",
        "its slot `Barred`",
        "bare.sent",
    );
    passed("a header layer is left out of a slot without headers");

    let outcome = refusal(slot_with_headers(Bus::new()), headed).await;
    assert_eq!(outcome, None, "names with headers start");
    assert_eq!(
        left_out(),
        Vec::<String>::new(),
        "names with headers leave nothing out"
    );
    passed("a header layer over a slot with headers runs");
}

/// Set once the apps of [`check_told`] run, so their publishes are what finds that the `late.`
/// names have no headers.
#[cfg(feature = "alloc")]
static LATE: AtomicBool = AtomicBool::new(false);

#[cfg(feature = "alloc")]
#[derive(Clone)]
struct LateQueue(LocalMemoryPublisher<4>);

#[cfg(feature = "alloc")]
impl Publisher for LateQueue {
    type Payload = <LocalMemoryPublisher<4> as Publisher>::Payload;
    type Error = <LocalMemoryPublisher<4> as Publisher>::Error;
    type Options = <LocalMemoryPublisher<4> as Publisher>::Options;

    fn carries_headers(&self, destination: &str) -> bool {
        !(LATE.load(Ordering::Relaxed) && destination.starts_with("late."))
    }

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.0.send(msg, options, by).await
    }
}

#[cfg(feature = "alloc")]
#[derive(Clone, Copy)]
struct LatePublish;

#[cfg(feature = "alloc")]
impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for LatePublish {
    type Live = LateQueue;

    async fn pair(self, connected: &ConnectedLocalMemoryBroker<4>) -> Result<LateQueue, PairError> {
        Ok(LateQueue(LocalMemoryPublish.pair(connected).await?))
    }
}

/// A message of a slot whose destination the body names.
#[cfg(feature = "alloc")]
#[derive(Outgoing, Serialized)]
struct Unnamed(Vec<u8>);

#[cfg(feature = "alloc")]
#[derive(OutSlot)]
#[publishes(Unnamed)]
struct Open;

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/open-a"))]
async fn open_a(job: &Job<'_>, Out(out): Out<impl Publisher, Open>) -> HandlerOutcome {
    let out = out.clone();
    let message = Unnamed(job.0.to_vec());
    match out.message(&message).to("bare.open").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/open-b"))]
async fn open_b(job: &Job<'_>, Out(out): Out<impl Publisher, Open>) -> HandlerOutcome {
    let out = out.clone();
    let message = Unnamed(job.0.to_vec());
    match out.message(&message).to("bare.open").publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[cfg(feature = "alloc")]
#[derive(Serialize, Outgoing)]
#[outgoing(name = "late.reply")]
struct LateReply {
    id: u8,
}

#[cfg(feature = "alloc")]
#[derive(Serialize, Outgoing)]
#[outgoing(name = "late.batch")]
struct LateBatch {
    id: u8,
}

#[cfg(feature = "alloc")]
#[derive(Outgoing, Serialized)]
#[outgoing(name = "late.ready")]
struct LateReady(Vec<u8>);

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/reply-a"), reply)]
async fn late_reply_a(job: &Job<'_>) -> LateReply {
    LateReply { id: job.0[0] }
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/reply-b"), reply)]
async fn late_reply_b(job: &Job<'_>) -> LateReply {
    LateReply { id: job.0[0] }
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/batch-a"), reply)]
async fn late_batch_a(jobs: &[Job<'_>]) -> Vec<LateBatch> {
    jobs.iter().map(|job| LateBatch { id: job.0[0] }).collect()
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/batch-b"), reply)]
async fn late_batch_b(jobs: &[Job<'_>]) -> Vec<LateBatch> {
    jobs.iter().map(|job| LateBatch { id: job.0[0] }).collect()
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/ready-a"), reply)]
async fn late_ready_a(job: &Job<'_>) -> LateReady {
    LateReady(job.0.to_vec())
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/ready-b"), reply)]
async fn late_ready_b(job: &Job<'_>) -> LateReady {
    LateReady(job.0.to_vec())
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/spent-a"))]
async fn spent_a(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry()
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/spent-b"))]
async fn spent_b(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry()
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/spent-batch-a"))]
async fn spent_batch_a(jobs: &[Job<'_>]) -> HandlerOutcome {
    let _ = jobs[0].0;
    HandlerOutcome::retry()
}

#[cfg(feature = "alloc")]
#[subscriber(LocalMemorySource::new("bus/spent-batch-b"))]
async fn spent_batch_b(jobs: &[Job<'_>]) -> HandlerOutcome {
    let _ = jobs[0].0;
    HandlerOutcome::retry()
}

/// Two registrations under the app layer.
#[cfg(feature = "alloc")]
macro_rules! two_mounts {
    ($name:ident, |$b:ident| $mounts:expr) => {
        fn $name(bus: Bus) -> EmbeddedApp<impl Mounts> {
            EmbeddedApp::new().with_broker(bus, |$b| $mounts)
        }
    };
}

#[cfg(feature = "alloc")]
two_mounts!(two_slots, |b| b
    .publish_layer(Trace)
    .include(open_a)
    .out(Open, ByNamePublish)
    .include(open_b)
    .out(Open, ByNamePublish));
#[cfg(feature = "alloc")]
two_mounts!(two_replies, |b| b
    .publish_layer(Trace)
    .include(late_reply_a)
    .out_reply(LatePublish)
    .include(late_reply_b)
    .out_reply(LatePublish));
#[cfg(feature = "alloc")]
two_mounts!(two_batch_replies, |b| b
    .publish_layer(Trace)
    .include(late_batch_a.batch(2))
    .out_reply(LatePublish)
    .include(late_batch_b.batch(2))
    .out_reply(LatePublish));
#[cfg(feature = "alloc")]
two_mounts!(two_ready_replies, |b| b
    .publish_layer(Trace)
    .include(late_ready_a)
    .out_reply(LatePublish)
    .include(late_ready_b)
    .out_reply(LatePublish));
#[cfg(feature = "alloc")]
two_mounts!(two_dead_letters, |b| b
    .publish_layer(Trace)
    .include(spent_a)
    .max_attempts(1)
    .dead_letter("late.dead")
    .out_retry(LatePublish)
    .to("bus/later")
    .retry_capacity::<1>()
    .include(spent_b)
    .max_attempts(1)
    .dead_letter("late.dead")
    .out_retry(LatePublish)
    .to("bus/later")
    .retry_capacity::<1>());
#[cfg(feature = "alloc")]
two_mounts!(two_batch_dead_letters, |b| b
    .publish_layer(Trace)
    .include(spent_batch_a.batch(2))
    .max_attempts(1)
    .dead_letter("late.dead")
    .out_retry(LatePublish)
    .to("bus/later")
    .retry_capacity::<2>()
    .include(spent_batch_b.batch(2))
    .max_attempts(1)
    .dead_letter("late.dead")
    .out_retry(LatePublish)
    .to("bus/later")
    .retry_capacity::<2>());

/// How many publishes said they left a layer out, over three rounds of one message to each of
/// `subjects`.
#[cfg(feature = "alloc")]
async fn told_at_publishes(
    app: EmbeddedApp<impl Mounts>,
    bus: &Bus,
    control: &Control,
    subjects: [&str; 2],
) -> usize {
    LATE.store(false, Ordering::Relaxed);
    let drive = async {
        settle().await;
        LATE.store(true, Ordering::Relaxed);
        drop(left_out());
        for _ in 0..3 {
            for subject in subjects {
                publish(bus, subject, b"a").await;
                settle().await;
            }
        }
        mem::take(&mut *WARNED.0.lock().expect("the log"))
            .iter()
            .filter(|line| line.contains("is left out of the publish"))
            .count()
    };
    match select(app.logger(LogLogger).run(control), drive).await {
        Either::First(outcome) => panic!("the app stopped with {outcome:?}"),
        Either::Second(lines) => lines,
    }
}

/// The clones of one slot say it once, and no two registrations share what they said.
#[cfg(feature = "alloc")]
async fn check_told(stand: &'static Stand) {
    macro_rules! told {
        ($index:expr, $app:ident, $a:literal, $b:literal) => {{
            let bus = &stand.told_buses[$index];
            let lines = Box::pin(told_at_publishes(
                $app(bus.clone()),
                bus,
                &stand.told[$index],
                [$a, $b],
            ))
            .await;
            assert_eq!(lines, 2, stringify!($app));
        }};
    }
    told!(0, two_slots, "bus/open-a", "bus/open-b");
    told!(1, two_replies, "bus/reply-a", "bus/reply-b");
    told!(2, two_batch_replies, "bus/batch-a", "bus/batch-b");
    told!(3, two_ready_replies, "bus/ready-a", "bus/ready-b");
    told!(4, two_dead_letters, "bus/spent-a", "bus/spent-b");
    told!(
        5,
        two_batch_dead_letters,
        "bus/spent-batch-a",
        "bus/spent-batch-b"
    );
    passed("the clones of a slot say it once and each registration says it itself");
}

#[embassy_executor::task]
async fn drive(stand: &'static Stand) {
    check_counted(stand).await;
    check_restarting(stand).await;
    check_header_counts(stand).await;
    check_refusals(stand).await;
    #[cfg(feature = "alloc")]
    check_zero_counts(stand).await;
    check_one_attempt(stand).await;
    #[cfg(feature = "alloc")]
    check_slots(stand).await;
    #[cfg(feature = "alloc")]
    check_layers(stand).await;
    #[cfg(feature = "alloc")]
    check_told(stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();
    #[cfg(feature = "alloc")]
    {
        log::set_logger(&WARNED).expect("the first logger of the process");
        log::set_max_level(LevelFilter::Warn);
    }

    let stand: &'static Stand = STAND.init(Stand {
        once: Control::new(),
        once_bus: Bus::new(),
        twice: Control::new(),
        refused: [const { Control::new() }; 6],
        #[cfg(feature = "alloc")]
        zeros: [const { Control::new() }; 2],
        #[cfg(feature = "alloc")]
        slots: [const { Control::new() }; 2],
        #[cfg(feature = "alloc")]
        layers: [const { Control::new() }; 14],
        #[cfg(feature = "alloc")]
        told: [const { Control::new() }; 6],
        #[cfg(feature = "alloc")]
        told_buses: array::from_fn(|_| Bus::new()),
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
