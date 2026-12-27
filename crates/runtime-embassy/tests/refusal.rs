//! A cap that neither the broker nor a header on the retry copy counts is refused at startup,
//! where only a value knows it: the envelope a publisher picks by name, and the mode of a
//! subscription. So is a header layer over a destination without headers by name (a reply, a
//! retry copy, a dead letter, a slot) and a list of layers over a queue without headers.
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

#[cfg(feature = "alloc")]
use bare::Trace;
use bare::{BarePublish, Bus, ByNameBroker, ByNamePublish, FRESH, Jobs, Mode, Moded, Uncounted};
#[cfg(feature = "alloc")]
use core::pin::Pin;
use embassy_executor::Spawner;
use embassy_futures::select::{Either, select};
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
use ruststream::{AddressedCopies, Bare, Counted, Deserialized, nonzero, subscriber};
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
    answer_batch.batch(nonzero!(2)),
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
            .include(on_named_batch.batch(nonzero!(2)))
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

/// Holds a layer refusal to the position and destination it names.
#[cfg(feature = "alloc")]
fn assert_needs_headers(
    outcome: Option<&str>,
    subscription: &str,
    layer: &str,
    position: &str,
    destination: &str,
) {
    let text = outcome.expect("the app is refused at startup");
    let why = format!(
        "subscription `{subscription}`: publish layer `{layer}` needs headers, and the \
         publisher of {position} writes no headers to {destination}."
    );
    assert!(text.contains(&why), "{text}");
}

/// A header layer over a position of a local chain whose destination has no headers.
#[cfg(feature = "alloc")]
async fn check_layers(stand: &'static Stand) {
    let mut controls = stand.layers.iter();
    let mut next = || controls.next().expect("a control per app");

    let outcome = Box::pin(refusal(reply_by_name(Bus::new()), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bus/ask",
        "Trace",
        "its replies",
        "`bare.replies`",
    );
    passed("a header layer over a reply without headers by name is refused");

    let outcome = Box::pin(refusal(batch_reply_by_name(Bus::new()), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bus/ask-batch",
        "Trace",
        "its replies",
        "`bare.replies`",
    );
    passed("a batch reply is refused as a single one is");

    let outcome = Box::pin(refusal(listed_bare_reply(Bus::new()), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bus/ask",
        "Listed",
        "its replies",
        "`bare.replies`",
    );
    passed("a list over a queue without headers is refused");

    let outcome = Box::pin(refusal(copies_by_default(Bus::new(), Trace), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bare.jobs",
        "Trace",
        "its retry copies",
        "`bare.jobs`",
    );
    passed("a header layer over retry copies without headers is refused");

    let outcome = Box::pin(refusal(batch_copies_named(Bus::new(), Trace), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bus/batches",
        "Trace",
        "its retry copies",
        "`bare.later`",
    );
    passed("a batch registration's copies are refused as a single one's are");

    let outcome = Box::pin(refusal(dead_letter_by_name(Bus::new(), Trace), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bus/jobs",
        "Trace",
        "its dead letters",
        "`bare.dead`",
    );
    passed("a header layer over a dead letter without headers is refused");

    let outcome = Box::pin(refusal(slot_in_a_router(Bus::new()), next())).await;
    assert_needs_headers(
        outcome.as_deref(),
        "bus/to-bare",
        "Trace",
        "its slot `Barred`",
        "`bare.sent`",
    );
    passed("a router's slot without headers is refused");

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
    #[cfg(feature = "alloc")]
    slots: [Control; 2],
    #[cfg(feature = "alloc")]
    layers: [Control; 14],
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

/// Which side of a registration has no headers.
#[derive(Clone, Copy)]
enum NoHeaders<'a> {
    /// The publisher of the copies, at this destination.
    Publisher(&'a str),
    /// The subscription, which reads the payload alone.
    Subscription,
}

/// Holds a refusal to the text that names the registration's problem. Without `alloc` the text
/// goes to the log, and the error carries the name of the step that refused.
fn assert_refused(outcome: Option<&str>, side: NoHeaders<'_>, broker: &str) {
    let text = outcome.expect("the app is refused at startup");
    if cfg!(feature = "alloc") {
        let (header, remedy) = match side {
            NoHeaders::Publisher(destination) => (
                format!("a retry copy to `{destination}` is sent without headers"),
                "Name a publisher that writes headers with `.out_retry(policy)`",
            ),
            NoHeaders::Subscription => (
                "this subscription reads the payload alone, so a count in a header never comes \
                 back to it"
                    .to_owned(),
                "no publisher named with `.out_retry(..)` helps here",
            ),
        };
        let why = format!(
            "`max_attempts(3)` cannot be applied: nothing counts the attempts. The broker's \
             count: {broker}. The retry header: {header}. "
        );
        assert!(text.contains(&why), "{text}");
        assert!(text.contains(remedy), "{text}");
    } else {
        assert!(text.contains("retry count"), "{text}");
    }
}

const UNCOUNTED: &str = "this subscription does not declare that the broker counts its deliveries";

async fn check_refusals(stand: &'static Stand) {
    let [first, second, third, fourth, fifth, sixth] = &stand.refused;

    let outcome = refusal(by_default(Bus::new()), first).await;
    assert_refused(
        outcome.as_deref(),
        NoHeaders::Publisher("bare.jobs"),
        UNCOUNTED,
    );
    passed("a default publisher that drops headers by name is refused");

    let outcome = refusal(batch_by_default(Bus::new()), second).await;
    assert_refused(
        outcome.as_deref(),
        NoHeaders::Publisher("bare.batches"),
        UNCOUNTED,
    );
    passed("a batch registration is refused as a single one is");

    let outcome = refusal(named(Bus::new()), third).await;
    assert_refused(
        outcome.as_deref(),
        NoHeaders::Publisher("bare.later"),
        UNCOUNTED,
    );
    passed("a publisher named for the copies is asked about the name it sends to");

    let outcome = refusal(named_batch(Bus::new()), fourth).await;
    assert_refused(
        outcome.as_deref(),
        NoHeaders::Publisher("bare.later"),
        UNCOUNTED,
    );
    passed("a batch registration with a named publisher is refused");

    let outcome = refusal(fresh(Bus::new()), fifth).await;
    assert_refused(outcome.as_deref(), NoHeaders::Publisher("bus/fresh"), FRESH);
    passed("a mode that keeps no count is refused with its reason");

    let outcome = refusal(bare_fresh(Bus::new()), sixth).await;
    assert_refused(outcome.as_deref(), NoHeaders::Subscription, FRESH);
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

/// A header layer over a slot is judged by the name the slot's dictionary declares.
#[cfg(feature = "alloc")]
async fn check_slots(stand: &'static Stand) {
    let [bare, headed] = &stand.slots;

    let outcome = refusal(slot_without_headers(Bus::new()), bare).await;
    let text = outcome.expect("the app is refused at startup");
    let why = "subscription `bus/to-bare`: publish layer `Trace` needs headers, and the \
               publisher of its slot `Barred` writes no headers to `bare.sent`.";
    assert!(text.contains(why), "{text}");
    passed("a header layer over a slot without headers is refused");

    let outcome = refusal(slot_with_headers(Bus::new()), headed).await;
    assert_eq!(outcome, None, "names with headers are not refused");
    passed("a header layer over a slot with headers starts");
}

#[embassy_executor::task]
async fn drive(stand: &'static Stand) {
    check_counted(stand).await;
    check_restarting(stand).await;
    check_header_counts(stand).await;
    check_refusals(stand).await;
    #[cfg(feature = "alloc")]
    check_slots(stand).await;
    #[cfg(feature = "alloc")]
    check_layers(stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        refused: [const { Control::new() }; 6],
        #[cfg(feature = "alloc")]
        slots: [const { Control::new() }; 2],
        #[cfg(feature = "alloc")]
        layers: [const { Control::new() }; 14],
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
