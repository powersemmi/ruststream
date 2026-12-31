//! A handler of one message beside a store of retries publishes through an `Out` slot from the
//! copy the store kept, on the build without `alloc`, under an allocator that fails the framework's
//! own allocations.
//!
//! The app builds with no `recursion_limit` attribute, so an `Out` form beside a store that nests
//! the futures of an app deeper than the compiler's default limit fails this build.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use assert_no_alloc::AllocDisabler;
use futures::executor::block_on;
use futures::{Stream, StreamExt};
use ruststream::codec::PostcardCodec;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryBus, LocalMemoryPublish,
    LocalMemoryPublisher, LocalMemorySource,
};
use ruststream::runtime::{
    BoxError, EmbeddedApp, HandlerOutcome, MountSteps, Mounts, Out, Outgoing as WireOut,
    PublishLayer, PublishNext, PublishPipeline, RETRY_COUNT_HEADER,
};
use ruststream::testing::Outcome;
use ruststream::testing::embedded::TestApp;
use ruststream::{
    AckError, AddressedCopies, Bare, BrokerMoves, ConnectedBroker, FromFramework, HEADER_ENTRIES,
    Headers, IncomingMessage, OutSlot, Outgoing, OutgoingFor, PairError, PublishMessageError,
    PublishOutcome, PublishPolicy, Publisher, RedeliveryAddress, RedeliveryAddressed, Serialized,
    Settle, Subscriber, SubscriptionSource, nonzero, subscriber,
};
use serde::Deserialize;

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// This test's bus.
static BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// The delay the handler asks its retry for.
const LATER: Duration = Duration::from_secs(5);

/// An ask, decoded by the codec.
#[derive(Deserialize)]
struct Ask {
    id: u8,
}

/// The entry the handler writes to the audit log: the ask's id as its own bytes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "audit-log")]
struct Entry([u8; 1]);

/// The slot audit entries leave through.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// A message the test publishes, to the destination it names: postcard bytes, so `[id]` is an ask.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// Asks for a first delivery back later, and writes the entry from the copy the store kept.
#[subscriber(LocalMemorySource::new("asks"))]
async fn on_ask(
    ask: &Ask,
    ctx: &mut Context<'_>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_none() {
        return HandlerOutcome::retry_after(LATER);
    }
    match audit.message(&Entry([ask.id])).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[ruststream::app(runtime = embassy)]
fn audit_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_ask)
            .out(Audit, LocalMemoryPublish)
            .retry_capacity::<2>()
    })
}

#[test]
fn an_out_slot_publishes_from_the_copy_a_store_kept_without_allocation()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(audit_app(Bus::new(&BUS))).await?;
        tb.broker::<Bus>()
            .message(&Sent(&[7]))
            .to("asks")
            .publish()
            .await?;
        tb.out::<Audit>().assert_not_called();

        tb.advance(LATER).await?;
        tb.out::<Audit>().assert_called_once().with_raw(&[7]);
        tb.shutdown().await?;
        Ok(())
    })
}

/// The buses of the scenario below.
static BARE_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
static HEADED_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// Deliveries of the queue whose copies leave without headers, and of the one whose copies keep
/// them.
static BARE_SEEN: AtomicU32 = AtomicU32::new(0);
static HEADED_SEEN: AtomicU32 = AtomicU32::new(0);

type Form = <LocalMemoryPublisher<4> as Publisher>::Payload;

/// A publisher whose envelope is the payload alone, refusing a message with headers.
#[derive(Clone)]
struct BareQueue(LocalMemoryPublisher<4>);

impl Publisher for BareQueue {
    type Payload = Bare<Form>;
    type Error = io::Error;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Bare<Form>>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Bare<Form>> {
        if !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::ErrorKind::Unsupported.into()));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|_| PublishMessageError::new(io::ErrorKind::BrokenPipe.into()))
    }
}

#[derive(Clone, Copy, Default)]
struct BarePublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedLocalMemoryBroker<4>) -> Result<BareQueue, PairError> {
        Ok(BareQueue(LocalMemoryPublish.pair(connected).await?))
    }
}

/// A publisher that picks the envelope by name: a `bare.` name keeps no headers, and refuses them.
#[derive(Clone)]
struct ByNameQueue(LocalMemoryPublisher<4>);

impl Publisher for ByNameQueue {
    type Payload = Form;
    type Error = io::Error;
    type Options = ();

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Form>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Form> {
        if !self.carries_headers(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::ErrorKind::Unsupported.into()));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|_| PublishMessageError::new(io::ErrorKind::BrokenPipe.into()))
    }
}

#[derive(Clone, Copy, Default)]
struct ByNamePublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for ByNamePublish {
    type Live = ByNameQueue;

    async fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<4>,
    ) -> Result<ByNameQueue, PairError> {
        Ok(ByNameQueue(LocalMemoryPublish.pair(connected).await?))
    }
}

/// Asks for the first delivery back later.
fn first_later(seen: &AtomicU32) -> HandlerOutcome {
    if seen.fetch_add(1, Ordering::Relaxed) == 0 {
        HandlerOutcome::retry_after(LATER)
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(LocalMemorySource::new("bare"))]
async fn on_bare(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    first_later(&BARE_SEEN)
}

#[subscriber(LocalMemorySource::new("headed"))]
async fn on_headed(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    first_later(&HEADED_SEEN)
}

#[ruststream::app(runtime = embassy)]
fn bare_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_bare)
            .out_retry(BarePublish)
            .retry_capacity::<1>()
    })
}

#[ruststream::app(runtime = embassy)]
fn headed_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_headed)
            .retry_capacity::<1>()
    })
}

#[subscriber(LocalMemorySource::new("bare.uncounted"))]
async fn on_uncounted(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    HandlerOutcome::retry_after(LATER)
}

#[ruststream::app(runtime = embassy)]
fn uncounted_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_uncounted)
            .max_attempts(nonzero!(3u32))
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
    })
}

/// Writes a header on everything it wraps.
#[derive(Clone)]
struct Trace;

impl PublishLayer for Trace {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut WireOut<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        out.headers_mut().insert("trace", "on")?;
        next.run(out).await
    }
}

/// The bus of the layered scenario.
static LAYERED_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// Deliveries of the queue whose copies a layer wraps, and the dead letters that arrived.
static LAYERED_SEEN: AtomicU32 = AtomicU32::new(0);
static LAYERED_DEAD: AtomicU32 = AtomicU32::new(0);

#[subscriber(LocalMemorySource::new("bare.layered"))]
async fn on_layered(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    first_later(&LAYERED_SEEN)
}

/// Asks for every delivery again, so the cap sends it on.
#[subscriber(LocalMemorySource::new("layered.capped"))]
async fn on_layered_capped(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("bare.layered.dead"))]
async fn on_layered_dead(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    LAYERED_DEAD.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

/// A header layer over copies and dead letters that go to names without headers.
#[ruststream::app(runtime = embassy)]
fn layered_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .publish_layer(Trace)
            .include(on_layered_dead)
            .include(on_layered)
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
            .include(on_layered_capped)
            .max_attempts(nonzero!(2u32))
            .dead_letter("bare.layered.dead")
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
    })
}

#[test]
fn a_retry_copy_and_a_dead_letter_leave_without_the_header_of_a_publish_layer()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(layered_app(Bus::new(&LAYERED_BUS))).await?;
        for to in ["bare.layered", "layered.capped"] {
            tb.broker::<Bus>()
                .message(&Sent(&[1]))
                .to(to)
                .publish()
                .await?;
        }
        tb.advance(LATER).await?;
        assert_eq!(
            LAYERED_SEEN.load(Ordering::Relaxed),
            2,
            "the copy came back"
        );
        assert_eq!(
            LAYERED_DEAD.load(Ordering::Relaxed),
            1,
            "the dead letter arrived"
        );
        tb.shutdown().await?;
        Ok(())
    })
}

/// A header map with no entry left for the retry count.
fn full_headers() -> Result<Headers, Box<dyn Error>> {
    let mut headers = Headers::new();
    for name in ["a", "b", "c", "d", "e", "f", "g", "h"]
        .into_iter()
        .take(HEADER_ENTRIES)
    {
        headers.insert(name, "1")?;
    }
    Ok(headers)
}

#[test]
fn a_copy_without_room_for_its_count_leaves_where_the_envelope_has_no_headers()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(bare_app(Bus::new(&BARE_BUS))).await?;
        tb.broker::<Bus>()
            .message(&Sent(&[1]))
            .to("bare")
            .with_headers(full_headers()?)
            .publish()
            .await?;
        assert_eq!(BARE_SEEN.load(Ordering::Relaxed), 1, "no requeue at once");
        tb.advance(LATER).await?;
        assert_eq!(BARE_SEEN.load(Ordering::Relaxed), 2, "the copy came back");
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_copy_without_room_for_its_count_is_a_requeue_where_the_envelope_has_headers()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(headed_app(Bus::new(&HEADED_BUS))).await?;
        tb.broker::<Bus>()
            .message(&Sent(&[1]))
            .to("headed")
            .with_headers(full_headers()?)
            .publish()
            .await?;
        assert_eq!(HEADED_SEEN.load(Ordering::Relaxed), 2, "requeued at once");
        tb.shutdown().await?;
        Ok(())
    })
}

/// The bus of the refused app.
static UNCOUNTED_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_cap_nothing_counts_is_refused_at_startup() {
    block_on(async {
        let started = TestApp::start(uncounted_app(Bus::new(&UNCOUNTED_BUS))).await;
        let Err(refused) = started else {
            panic!("the app started with a cap nothing counts");
        };
        // The text goes to the log, and the error carries the name of the step that refused.
        let mut step: &dyn Error = &refused;
        while let Some(source) = step.source() {
            step = source;
        }
        assert!(step.to_string().contains("retry count"), "{refused:?}");
    });
}

/// The bus of the scenario below.
static HELD_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// What [`Held`] opens underneath: the bus's own subscription.
type BusSubscriber =
    <LocalMemorySource as SubscriptionSource<ConnectedLocalMemoryBroker<4>>>::Subscriber;

/// A subscription whose broker takes a delayed redelivery on its own timer.
#[derive(Clone)]
struct Held(LocalMemorySource);

impl Held {
    fn new(name: &'static str) -> Self {
        Self(LocalMemorySource::new(name))
    }
}

impl SubscriptionSource<ConnectedLocalMemoryBroker<4>> for Held {
    type Subscriber = HeldSubscriber;
    type Copies = BrokerMoves;

    fn name(&self) -> &str {
        SubscriptionSource::<ConnectedLocalMemoryBroker<4>>::name(&self.0)
    }

    async fn subscribe(
        self,
        connected: &ConnectedLocalMemoryBroker<4>,
    ) -> Result<HeldSubscriber, <ConnectedLocalMemoryBroker<4> as ConnectedBroker>::Error> {
        Ok(HeldSubscriber(self.0.subscribe(connected).await?))
    }
}

struct HeldSubscriber(BusSubscriber);

impl Subscriber for HeldSubscriber {
    type Message = HeldDelivery<<BusSubscriber as Subscriber>::Message>;
    type Error = <BusSubscriber as Subscriber>::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + '_ {
        self.0.stream().map(|delivery| delivery.map(HeldDelivery))
    }
}

struct HeldDelivery<Inner>(Inner);

impl<Inner: IncomingMessage> IncomingMessage for HeldDelivery<Inner> {
    fn payload(&self) -> &[u8] {
        self.0.payload()
    }

    fn headers(&self) -> &Headers {
        self.0.headers()
    }
}

impl<Inner: Settle> Settle for HeldDelivery<Inner> {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.0.ack()
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.0.nack(requeue)
    }

    fn supports_nack_after(&self) -> bool {
        true
    }

    // The delay outlasts the test, so the delivery only has to leave the bus.
    fn nack_after(self, _delay: Duration) -> impl Future<Output = Result<(), AckError>> {
        self.0.ack()
    }
}

#[subscriber(Held::new("held"))]
async fn on_held(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    HandlerOutcome::retry_after(LATER)
}

#[ruststream::app(runtime = embassy)]
fn held_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.with_codec(PostcardCodec).include(on_held))
}

#[test]
fn a_delay_the_broker_holds_is_recorded_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(held_app(Bus::new(&HELD_BUS))).await?;
        tb.broker::<Bus>()
            .message(&Sent(&[1]))
            .to("held")
            .publish()
            .await?;
        let outcomes = tb
            .broker::<Bus>()
            .subscriber("held")
            .assert_called_once()
            .outcomes();
        assert_eq!(outcomes, [Outcome::Nack]);
        tb.shutdown().await?;
        Ok(())
    })
}

/// A queue whose entries are the payload alone.
#[derive(Clone)]
struct Raw(LocalMemorySource);

impl Raw {
    fn new(name: &'static str) -> Self {
        Self(LocalMemorySource::new(name))
    }
}

impl SubscriptionSource<ConnectedLocalMemoryBroker<4>> for Raw {
    type Subscriber = RawSubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        SubscriptionSource::<ConnectedLocalMemoryBroker<4>>::name(&self.0)
    }

    async fn subscribe(
        self,
        connected: &ConnectedLocalMemoryBroker<4>,
    ) -> Result<RawSubscriber, <ConnectedLocalMemoryBroker<4> as ConnectedBroker>::Error> {
        Ok(RawSubscriber(self.0.subscribe(connected).await?))
    }
}

impl RedeliveryAddressed<ConnectedLocalMemoryBroker<4>> for Raw {
    fn redelivery_address(
        &self,
        connected: &ConnectedLocalMemoryBroker<4>,
    ) -> impl Future<
        Output = Result<
            RedeliveryAddress,
            <ConnectedLocalMemoryBroker<4> as ConnectedBroker>::Error,
        >,
    > {
        self.0.redelivery_address(connected)
    }
}

struct RawSubscriber(BusSubscriber);

impl Subscriber for RawSubscriber {
    type Message = <BusSubscriber as Subscriber>::Message;
    type Error = <BusSubscriber as Subscriber>::Error;

    const READS_HEADERS: bool = false;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + '_ {
        self.0.stream()
    }
}

/// The buses of the scenarios below.
static ONCE_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
static TWICE_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// Deliveries under each declaration of one attempt, and the dead letters.
static ONCE_SEEN: [AtomicU32; 3] = [const { AtomicU32::new(0) }; 3];
static ONCE_DEAD: AtomicU32 = AtomicU32::new(0);

#[subscriber(Raw::new("once-lone"))]
async fn on_once_lone(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    ONCE_SEEN[0].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry()
}

#[subscriber(Raw::new("once-cap"))]
async fn on_once_cap(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    ONCE_SEEN[1].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry_after(LATER)
}

#[subscriber(Raw::new("once-both"))]
async fn on_once_both(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    ONCE_SEEN[2].fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("bare.once.dead"))]
async fn see_once_dead(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    ONCE_DEAD.fetch_add(1, Ordering::Relaxed);
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn once_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_once_lone)
            .dead_letter("bare.once.dead")
            .out_retry(BarePublish)
            .retry_capacity::<1>()
            .include(on_once_cap)
            .max_attempts(nonzero!(1u32))
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
            .include(on_once_both)
            .max_attempts(nonzero!(1u32))
            .dead_letter("bare.once.dead")
            .out_retry(ByNamePublish)
            .retry_capacity::<1>()
            .include(see_once_dead)
    })
}

#[subscriber(Raw::new("twice"))]
async fn on_twice(ask: &Ask) -> HandlerOutcome {
    let _ = ask.id;
    HandlerOutcome::retry_after(LATER)
}

#[ruststream::app(runtime = embassy)]
fn twice_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_twice)
            .max_attempts(nonzero!(2u32))
            .retry_capacity::<1>()
    })
}

// Each declaration allows one attempt: the message is handed over once, and the dead letter
// arrives through publishers that refuse a header.
#[test]
fn one_attempt_needs_no_count() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(once_app(Bus::new(&ONCE_BUS))).await?;
        for to in ["once-lone", "once-cap", "once-both"] {
            tb.broker::<Bus>()
                .message(&Sent(&[1]))
                .to(to)
                .publish()
                .await?;
        }
        tb.advance(LATER).await?;
        assert_eq!(
            ONCE_SEEN
                .each_ref()
                .map(|seen| seen.load(Ordering::Relaxed)),
            [1; 3],
            "each message once"
        );
        assert_eq!(ONCE_DEAD.load(Ordering::Relaxed), 2, "dead letters");
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_second_attempt_needs_a_count_the_subscription_reads() {
    block_on(async {
        let started = TestApp::start(twice_app(Bus::new(&TWICE_BUS))).await;
        let Err(refused) = started else {
            panic!("the app started with a cap nothing counts");
        };
        let mut step: &dyn Error = &refused;
        while let Some(source) = step.source() {
            step = source;
        }
        assert!(step.to_string().contains("retry count"), "{refused:?}");
    });
}
