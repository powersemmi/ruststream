//! A local router's publish layer runs on every publish position of the build without `alloc`: a
//! reply, a batch reply, an `Out` slot, a retry copy and a dead letter, under an allocator that
//! fails the framework's own allocations.
//!
//! One layer marks what it wraps with a header and a bare one appends a byte to the payload, and
//! each destination counts the messages that passed both.
//!
//! A reply that carries its own bytes passes the layers too: one is marked, one is refused, and
//! one goes through a publisher with base headers.
//!
//! A layer that needs headers is left out of what a publisher sends without them (a reply, ready
//! bytes, an `Out` slot, a retry copy): the app starts, warns of each, and the
//! messages arrive without what the layer writes.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::fmt::{self, Write as _};
use std::str;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use assert_no_alloc::AllocDisabler;
use futures::executor::block_on;
use log::{Level, LevelFilter, Log, Metadata, Record};
use ruststream::codec::PostcardCodec;
use ruststream::diagnostics::LogLogger;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryBus, LocalMemoryError,
    LocalMemoryPublish, LocalMemoryPublisher, LocalMemorySource,
};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, BoxError, EmbeddedApp, HandlerOutcome,
    MountSteps, Mounts, Out, Outcomes, Outgoing, PublishLayer, PublishNext, PublishPipeline,
    Router, SubscriberSettings,
};
use ruststream::testing::embedded::TestApp;
use ruststream::{
    Deserialized, FromFramework, Headers, OutSlot, Outgoing, OutgoingFor, PairError,
    PublishMessageError, PublishOutcome, PublishPolicy, Publisher, Serialized, nonzero, subscriber,
};
use serde::{Deserialize, Serialize};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

/// The board's bus: room for the subscriptions of the app.
type Bus = LocalMemoryBroker<4, 64, 16>;

/// This test's bus.
static BUS: LocalMemoryBus<4, 64, 16> = LocalMemoryBus::new();

/// The delay the retries ask for.
const LATER: Duration = Duration::from_secs(5);

/// The header the layer marks a message with.
const MARK: &str = "x-module";

/// Marks what leaves the router.
#[derive(Clone)]
struct Mark;

impl PublishLayer for Mark {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        out.headers_mut().insert(MARK, "1")?;
        next.run(out).await
    }
}

/// The byte the bare layer appends.
const FRAME: u8 = 0xAA;

/// Frames what leaves the router.
#[derive(Clone)]
struct Frame;

impl BarePublishLayer for Frame {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        out.payload_mut()?.extend_from_slice(&[FRAME])?;
        next.run(out).await
    }
}

/// The raw bytes of a delivery.
#[derive(Deserialized)]
struct Wire<'a>(&'a [u8]);

/// Whether both layers ran over a delivery.
fn passed(wire: &Wire<'_>, mark: Option<&str>) -> bool {
    mark.is_some() && wire.0.last() == Some(&FRAME)
}

/// An ask, decoded by the codec.
#[derive(Deserialize)]
struct Ask {
    id: u8,
}

/// The reply to one ask.
#[derive(Serialize, Outgoing)]
#[outgoing(name = "receipts")]
struct Receipt {
    id: u8,
}

/// The reply to one ask of a batch.
#[derive(Serialize, Outgoing)]
#[outgoing(name = "verdicts")]
struct Verdict {
    id: u8,
}

/// The entry the slot writes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "audit-log")]
struct Entry([u8; 1]);

#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// A reply that carries its own bytes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "exports")]
struct Export([u8; 1]);

/// A reply that carries its own bytes, through the publisher with base headers.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "based-exports")]
struct BasedExport([u8; 1]);

/// A reply that carries its own bytes, which a layer refuses.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "refused-exports")]
struct RefusedExport([u8; 1]);

/// The header of [`Based`]'s base.
const BASE: &str = "x-tenant";

/// The bus publisher with a header of its own on every message.
#[derive(Clone)]
struct Based(LocalMemoryPublisher<4, 64, 16>, Headers);

impl Publisher for Based {
    type Payload = Form;
    type Error = LocalMemoryError;
    type Options = ();

    fn base_headers(&self) -> Option<&Headers> {
        Some(&self.1)
    }

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Form>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, LocalMemoryError, Form> {
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(failed.into_error()))
    }
}

#[derive(Clone, Copy)]
struct BasedPublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<4, 64, 16>> for BasedPublish {
    type Live = Based;

    async fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<4, 64, 16>,
    ) -> Result<Based, PairError> {
        let mut base = Headers::new();
        base.insert(BASE, "acme").expect("the base fits");
        Ok(Based(LocalMemoryPublish.pair(connected).await?, base))
    }
}

/// Refuses the publishes to `refused-exports`.
#[derive(Clone)]
struct Refuse;

impl PublishLayer for Refuse {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        if out.name() == "refused-exports" {
            REFUSALS.fetch_add(1, Ordering::Relaxed);
            return Err(LocalMemoryError::ShutDown.into());
        }
        next.run(out).await
    }
}

/// A message the test publishes: postcard bytes, so `[id]` is an ask.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// The marked messages each position delivered.
static REPLIED: AtomicU32 = AtomicU32::new(0);
static BATCH_REPLIED: AtomicU32 = AtomicU32::new(0);
static SLOTTED: AtomicU32 = AtomicU32::new(0);
static COPIED: AtomicU32 = AtomicU32::new(0);
static BURIED: AtomicU32 = AtomicU32::new(0);
static EXPORTED: AtomicU32 = AtomicU32::new(0);
static BASED: AtomicU32 = AtomicU32::new(0);
static REFUSALS: AtomicU32 = AtomicU32::new(0);
static DELIVERED_REFUSED: AtomicU32 = AtomicU32::new(0);
/// The messages each position delivered without the mark, and the deliveries of `again`.
static UNMARKED: AtomicU32 = AtomicU32::new(0);
static ASKED_AGAIN: AtomicU32 = AtomicU32::new(0);

fn unmarked(mark: Option<&str>) {
    if mark.is_none() {
        UNMARKED.fetch_add(1, Ordering::Relaxed);
    }
}

fn count(marked: bool, at: &AtomicU32) -> HandlerOutcome {
    if marked {
        at.fetch_add(1, Ordering::Relaxed);
    }
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("asks"), reply)]
async fn answer(ask: &Ask) -> Receipt {
    Receipt { id: ask.id }
}

#[subscriber(LocalMemorySource::new("batches"), reply)]
async fn answer_batch(asks: &[Ask]) -> Outcomes<Verdict, 3> {
    asks.iter().map(|ask| Verdict { id: ask.id }).collect()
}

#[subscriber(LocalMemorySource::new("forwarded"))]
async fn forward(ask: &Ask, Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    match audit.message(&Entry([ask.id])).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// Asks for the delivery back until the copy the layer marked arrives.
#[subscriber(LocalMemorySource::new("again"))]
async fn again(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    if !passed(wire, ctx.headers().get_str(MARK)) {
        return HandlerOutcome::retry_after(LATER);
    }
    count(true, &COPIED)
}

/// Asks for one copy, and counts it where it arrives unmarked.
#[subscriber(LocalMemorySource::new("again"))]
async fn again_once(_wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    if ASKED_AGAIN.fetch_add(1, Ordering::Relaxed) == 0 {
        return HandlerOutcome::retry_after(LATER);
    }
    unmarked(ctx.headers().get_str(MARK));
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("spent"))]
async fn spend(_ask: &Ask) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("export-asks"), reply)]
async fn export(ask: &Ask) -> Export {
    Export([ask.id])
}

#[subscriber(LocalMemorySource::new("based-asks"), reply)]
async fn export_based(ask: &Ask) -> BasedExport {
    BasedExport([ask.id])
}

#[subscriber(LocalMemorySource::new("refused-asks"), reply)]
async fn export_refused(ask: &Ask) -> RefusedExport {
    RefusedExport([ask.id])
}

#[subscriber(LocalMemorySource::new("exports"))]
async fn on_export(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(passed(wire, ctx.headers().get_str(MARK)), &EXPORTED)
}

#[subscriber(LocalMemorySource::new("based-exports"))]
async fn on_based(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    let based = ctx.headers().get_str(BASE) == Some("acme");
    count(based && passed(wire, ctx.headers().get_str(MARK)), &BASED)
}

#[subscriber(LocalMemorySource::new("refused-exports"))]
async fn on_refused(_wire: &Wire<'_>) -> HandlerOutcome {
    count(true, &DELIVERED_REFUSED)
}

#[subscriber(LocalMemorySource::new("receipts"))]
async fn on_receipt(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    unmarked(ctx.headers().get_str(MARK));
    count(passed(wire, ctx.headers().get_str(MARK)), &REPLIED)
}

#[subscriber(LocalMemorySource::new("verdicts"))]
async fn on_verdict(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(passed(wire, ctx.headers().get_str(MARK)), &BATCH_REPLIED)
}

#[subscriber(LocalMemorySource::new("audit-log"))]
async fn on_entry(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    unmarked(ctx.headers().get_str(MARK));
    count(passed(wire, ctx.headers().get_str(MARK)), &SLOTTED)
}

#[subscriber(LocalMemorySource::new("dead"))]
async fn on_dead(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(passed(wire, ctx.headers().get_str(MARK)), &BURIED)
}

#[ruststream::app(runtime = embassy)]
fn marked_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_receipt)
            .include(on_verdict)
            .include(on_entry)
            .include(on_dead)
            .merge(
                Router::local()
                    .publish_layer(Mark)
                    .publish_layer(Frame)
                    .include(answer)
                    .include(answer_batch.batch::<3>())
                    .include(forward)
                    .out(Audit, LocalMemoryPublish)
                    .include(again)
                    .retry_capacity::<1>()
                    .include(spend)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter("dead")
                    .retry_capacity::<1>(),
            )
    })
}

#[test]
fn a_local_routers_layer_runs_on_every_publish_position() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(marked_app(Bus::new(&BUS))).await?;
        for (name, at) in [
            ("asks", &REPLIED),
            ("batches", &BATCH_REPLIED),
            ("forwarded", &SLOTTED),
            ("again", &COPIED),
            ("spent", &BURIED),
        ] {
            tb.broker::<Bus>()
                .message(&Sent(&[1]))
                .to(name)
                .publish()
                .await?;
            tb.advance(LATER).await?;
            assert_eq!(at.load(Ordering::Relaxed), 1, "the publish of `{name}`");
        }
        tb.shutdown().await?;
        Ok(())
    })
}

/// The app of the replies that carry their own bytes: an app of its own keeps the future the
/// harness polls within a test thread's stack.
#[ruststream::app(runtime = embassy)]
fn export_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_export)
            .include(on_based)
            .include(on_refused)
            .merge(
                Router::local()
                    .publish_layer(Mark)
                    .publish_layer(Frame)
                    .publish_layer(Refuse)
                    .include(export)
                    .include(export_based)
                    .out_reply(BasedPublish)
                    .include(export_refused)
                    .build(),
            )
    })
}

/// The bus of the app above.
static EXPORT_BUS: LocalMemoryBus<4, 64, 16> = LocalMemoryBus::new();

#[test]
fn a_local_routers_layer_runs_on_a_reply_with_ready_bytes() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(export_app(Bus::new(&EXPORT_BUS))).await?;
        for name in ["export-asks", "based-asks", "refused-asks"] {
            tb.broker::<Bus>()
                .message(&Sent(&[1]))
                .to(name)
                .publish()
                .await?;
            tb.advance(LATER).await?;
        }
        assert_eq!(EXPORTED.load(Ordering::Relaxed), 1, "marked and framed");
        assert_eq!(BASED.load(Ordering::Relaxed), 1, "with the base headers");
        assert_eq!(REFUSALS.load(Ordering::Relaxed), 1);
        assert_eq!(DELIVERED_REFUSED.load(Ordering::Relaxed), 0);
        tb.shutdown().await?;
        Ok(())
    })
}

/// A publisher that writes headers to no name.
#[derive(Clone)]
struct NoHeaders(LocalMemoryPublisher<4, 64, 16>);

type Form = <LocalMemoryPublisher<4, 64, 16> as Publisher>::Payload;

impl Publisher for NoHeaders {
    type Payload = Form;
    type Error = LocalMemoryError;
    type Options = ();

    fn carries_headers(&self, _destination: &str) -> bool {
        false
    }

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Form>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, LocalMemoryError, Form> {
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(failed.into_error()))
    }
}

#[derive(Clone, Copy)]
struct NoHeadersPublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<4, 64, 16>> for NoHeadersPublish {
    type Live = NoHeaders;

    async fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<4, 64, 16>,
    ) -> Result<NoHeaders, PairError> {
        Ok(NoHeaders(LocalMemoryPublish.pair(connected).await?))
    }
}

/// What the app logs about its startup, written into a fixed buffer: the harness polls the app
/// under the failing allocator.
struct Startup(Mutex<Line>);

struct Line {
    bytes: [u8; 4096],
    len: usize,
}

impl fmt::Write for Line {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let room = self.bytes.len() - self.len;
        let take = text.len().min(room);
        self.bytes[self.len..self.len + take].copy_from_slice(&text.as_bytes()[..take]);
        self.len += take;
        Ok(())
    }
}

impl Log for Startup {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Warn
    }

    fn log(&self, record: &Record<'_>) {
        if ["ruststream::startup", "ruststream::lifecycle"].contains(&record.target()) {
            let mut line = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            // The buffer takes what fits and never fails.
            let _ = write!(line, "{}", record.args());
            drop(line);
        }
    }

    fn flush(&self) {}
}

static STARTUP: Startup = Startup(Mutex::new(Line {
    bytes: [0; 4096],
    len: 0,
}));

/// The bus of the app whose publisher writes no headers.
static BARE_BUS: LocalMemoryBus<4, 64, 16> = LocalMemoryBus::new();
/// The bus of the app whose ready bytes go without headers.
static WARNED_BUS: LocalMemoryBus<4, 64, 16> = LocalMemoryBus::new();

/// Every publish of this app goes through a publisher that writes no headers.
#[ruststream::app(runtime = embassy)]
fn bare_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().logger(LogLogger).with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_receipt)
            .include(on_entry)
            .merge(
                Router::local()
                    .publish_layer(Mark)
                    .include(answer)
                    .out_reply(NoHeadersPublish)
                    .include(forward)
                    .out(Audit, NoHeadersPublish)
                    .include(again_once)
                    .out_retry(NoHeadersPublish)
                    .retry_capacity::<1>(),
            )
    })
}

/// What startup warned of, holding each line to the layer and what it names.
#[track_caller]
fn assert_warned(expected: &[[&str; 3]]) {
    let line = STARTUP.0.lock().unwrap_or_else(PoisonError::into_inner);
    let text = str::from_utf8(&line.bytes[..line.len]).expect("the log is text");
    let warnings: Vec<&str> = text
        .split("should be a `BarePublishLayer`")
        .skip(1)
        .collect();
    for [subscription, publishes, destination] in expected {
        let mut fields = format!(" layer=Mark subscription={subscription} publishes={publishes}");
        if !destination.is_empty() {
            fields = format!("{fields} destination={destination}");
        }
        assert!(
            warnings.iter().any(|line| line.starts_with(&fields)),
            "{fields}: {text}"
        );
    }
    drop(line);
}

#[test]
fn a_header_layer_is_left_out_and_told_over_publishers_without_headers()
-> Result<(), Box<dyn Error>> {
    // On some platforms (macOS) a `std` mutex allocates on its first lock: take it here, or the
    // first lock is the logger's, under the failing allocator.
    drop(STARTUP.0.lock().unwrap_or_else(PoisonError::into_inner));
    log::set_logger(&STARTUP)?;
    log::set_max_level(LevelFilter::Warn);

    block_on(async {
        let tb = TestApp::start(bare_app(Bus::new(&BARE_BUS))).await?;
        for name in ["asks", "forwarded", "again"] {
            tb.broker::<Bus>()
                .message(&Sent(&[1]))
                .to(name)
                .publish()
                .await?;
            tb.advance(LATER).await?;
        }
        tb.shutdown().await?;
        Ok::<_, Box<dyn Error>>(())
    })?;
    // The reply, the slot and the copy.
    assert_eq!(UNMARKED.load(Ordering::Relaxed), 3);
    assert_warned(&[
        ["asks", "its replies", "receipts"],
        ["forwarded", "its slot `Audit`", "audit-log"],
        ["again", "its retry copies", "again"],
    ]);

    // The same layer over a reply that carries its own bytes.
    let app = EmbeddedApp::new()
        .logger(LogLogger)
        .with_broker(Bus::new(&WARNED_BUS), |b| {
            b.with_codec(PostcardCodec).merge(
                Router::local()
                    .publish_layer(Mark)
                    .include(export)
                    .out_reply(NoHeadersPublish)
                    .build(),
            )
        });
    block_on(async { TestApp::start(app).await?.shutdown().await })?;
    assert_warned(&[["export-asks", "its replies", "exports"]]);
    Ok(())
}

/// Picks the envelope by name: `bare.` names have no headers, and a message with some is refused
/// there. It has a base header of its own.
#[derive(Clone)]
struct Selective(Based);

impl Publisher for Selective {
    type Payload = Form;
    type Error = LocalMemoryError;
    type Options = ();

    fn base_headers(&self) -> Option<&Headers> {
        self.0.base_headers()
    }

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Form>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, LocalMemoryError, Form> {
        if !self.carries_headers(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(LocalMemoryError::ShutDown));
        }
        self.0.send(msg, options, by).await
    }
}

#[derive(Clone, Copy)]
struct SelectivePublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<4, 64, 16>> for SelectivePublish {
    type Live = Selective;

    async fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<4, 64, 16>,
    ) -> Result<Selective, PairError> {
        Ok(Selective(BasedPublish.pair(connected).await?))
    }
}

/// Moves what was for a name without headers to one with them.
#[derive(Clone)]
struct MoveOut;

impl BarePublishLayer for MoveOut {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        if out.name() == "bare.moving" {
            out.set_name("moved");
        }
        next.run(out).await
    }
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "bare.selected")]
struct BareReceipt {
    id: u8,
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "bare.moving")]
struct Moving {
    id: u8,
}

#[derive(Outgoing, Serialized)]
#[outgoing(name = "bare.entries")]
struct BareEntry([u8; 1]);

#[derive(Outgoing, Serialized)]
#[outgoing(name = "bare.moving")]
struct MovingEntry([u8; 1]);

#[derive(OutSlot)]
#[publishes(BareEntry, MovingEntry)]
struct Selected;

/// The messages that arrived with their own headers alone, the constant not fitting beside them.
static CROWDED: AtomicU32 = AtomicU32::new(0);

/// Publishes with as many headers as a map holds, to a name a layer moves to one with headers.
#[subscriber(LocalMemorySource::new("crowded-forwarded"))]
async fn forward_crowded(ask: &Ask, Out(out): Out<impl Publisher, Selected>) -> HandlerOutcome {
    let mut own = Headers::new();
    let mut key = *b"a";
    while own
        .insert(str::from_utf8(&key).expect("a letter"), "1")
        .is_ok()
    {
        key[0] += 1;
    }
    match out
        .message(&MovingEntry([ask.id]))
        .with_headers(own)
        .publish()
        .await
    {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

static BARE_RECEIPTS: AtomicU32 = AtomicU32::new(0);
static BARE_ENTRIES: AtomicU32 = AtomicU32::new(0);
static MOVED: AtomicU32 = AtomicU32::new(0);

#[subscriber(LocalMemorySource::new("selected-asks"), reply)]
async fn answer_bare(ask: &Ask) -> BareReceipt {
    BareReceipt { id: ask.id }
}

#[subscriber(LocalMemorySource::new("moving-asks"), reply)]
async fn answer_moving(ask: &Ask) -> Moving {
    Moving { id: ask.id }
}

#[subscriber(LocalMemorySource::new("selected-forwarded"))]
async fn forward_bare(ask: &Ask, Out(out): Out<impl Publisher, Selected>) -> HandlerOutcome {
    match out.message(&BareEntry([ask.id])).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber(LocalMemorySource::new("bare.selected"))]
async fn on_bare_receipt(_wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(ctx.headers().get_str(BASE).is_none(), &BARE_RECEIPTS)
}

#[subscriber(LocalMemorySource::new("bare.entries"))]
async fn on_bare_entry(_wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(ctx.headers().get_str(BASE).is_none(), &BARE_ENTRIES)
}

#[subscriber(LocalMemorySource::new("moved"))]
async fn on_moved(_wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    if ctx.headers().get_str("a").is_some() {
        return count(ctx.headers().get_str(BASE).is_none(), &CROWDED);
    }
    count(ctx.headers().get_str(BASE) == Some("acme"), &MOVED)
}

#[ruststream::app(runtime = embassy)]
fn selective_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_bare_receipt)
            .include(on_bare_entry)
            .include(on_moved)
            .merge(
                Router::local()
                    .publish_layer(MoveOut)
                    .include(answer_bare)
                    .out_reply(SelectivePublish)
                    .include(answer_moving)
                    .out_reply(SelectivePublish)
                    .include(forward_bare)
                    .out(Selected, SelectivePublish)
                    .include(forward_crowded)
                    .out(Selected, SelectivePublish)
                    .build(),
            )
    })
}

static SELECTIVE_BUS: LocalMemoryBus<4, 64, 16> = LocalMemoryBus::new();

#[test]
fn a_publishers_base_goes_only_to_names_that_keep_headers() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(selective_app(Bus::new(&SELECTIVE_BUS))).await?;
        for name in [
            "selected-asks",
            "moving-asks",
            "selected-forwarded",
            "crowded-forwarded",
        ] {
            tb.broker::<Bus>()
                .message(&Sent(&[7]))
                .to(name)
                .publish()
                .await?;
            tb.settle().await?;
        }
        assert_eq!(BARE_RECEIPTS.load(Ordering::Relaxed), 1, "encoded reply");
        assert_eq!(BARE_ENTRIES.load(Ordering::Relaxed), 1, "slot publish");
        assert_eq!(
            MOVED.load(Ordering::Relaxed),
            1,
            "renamed to a name with headers"
        );
        assert_eq!(
            CROWDED.load(Ordering::Relaxed),
            1,
            "a full map is sent without the constant"
        );
        tb.shutdown().await?;
        Ok(())
    })
}
