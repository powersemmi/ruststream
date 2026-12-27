//! A local router's publish layer runs on every publish position of the build without `alloc`: a
//! reply, a batch reply, an `Out` slot, a retry copy and a dead letter, under an allocator that
//! fails the framework's own allocations.
//!
//! One layer marks what it wraps with a header and a bare one appends a byte to the payload, and
//! each destination counts the messages that passed both.
//!
//! A layer that needs headers over a reply the publisher sends without them fails the startup,
//! and the log says why.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::fmt::{self, Write as _};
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
    Deserialized, FromFramework, OutSlot, Outgoing, OutgoingFor, PairError, PublishMessageError,
    PublishOutcome, PublishPolicy, Publisher, Serialized, nonzero, subscriber,
};
use serde::{Deserialize, Serialize};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

/// The board's bus: room for the nine subscriptions of the app.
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

/// A message the test publishes: postcard bytes, so `[id]` is an ask.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// The marked messages each position delivered.
static REPLIED: AtomicU32 = AtomicU32::new(0);
static BATCH_REPLIED: AtomicU32 = AtomicU32::new(0);
static SLOTTED: AtomicU32 = AtomicU32::new(0);
static COPIED: AtomicU32 = AtomicU32::new(0);
static BURIED: AtomicU32 = AtomicU32::new(0);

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

#[subscriber(LocalMemorySource::new("spent"))]
async fn spend(_ask: &Ask) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("receipts"))]
async fn on_receipt(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(passed(wire, ctx.headers().get_str(MARK)), &REPLIED)
}

#[subscriber(LocalMemorySource::new("verdicts"))]
async fn on_verdict(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    count(passed(wire, ctx.headers().get_str(MARK)), &BATCH_REPLIED)
}

#[subscriber(LocalMemorySource::new("audit-log"))]
async fn on_entry(wire: &Wire<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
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

/// The startup record, written into a fixed buffer: the harness polls the app under the failing
/// allocator.
struct Startup(Mutex<Line>);

struct Line {
    bytes: [u8; 1024],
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
        metadata.level() <= Level::Error
    }

    fn log(&self, record: &Record<'_>) {
        if record.target() == "ruststream::startup" {
            let mut line = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            // The buffer takes what fits and never fails.
            let _ = write!(line, "{}", record.args());
            drop(line);
        }
    }

    fn flush(&self) {}
}

static STARTUP: Startup = Startup(Mutex::new(Line {
    bytes: [0; 1024],
    len: 0,
}));

/// The bus of the refused app.
static REFUSED_BUS: LocalMemoryBus<4, 64, 16> = LocalMemoryBus::new();

#[test]
fn a_header_layer_over_a_reply_without_headers_fails_the_startup() -> Result<(), Box<dyn Error>> {
    // On some platforms (macOS) a `std` mutex allocates on its first lock: take it here, or the
    // first lock is the logger's, under the failing allocator.
    drop(STARTUP.0.lock().unwrap_or_else(PoisonError::into_inner));
    log::set_logger(&STARTUP)?;
    log::set_max_level(LevelFilter::Error);
    let app = EmbeddedApp::new()
        .logger(LogLogger)
        .with_broker(Bus::new(&REFUSED_BUS), |b| {
            b.with_codec(PostcardCodec).merge(
                Router::local()
                    .publish_layer(Mark)
                    .include(answer)
                    .out_reply(NoHeadersPublish)
                    .include(on_receipt),
            )
        });

    assert!(block_on(TestApp::start(app)).is_err());

    let line = STARTUP.0.lock().unwrap_or_else(PoisonError::into_inner);
    let text = str::from_utf8(&line.bytes[..line.len])?;
    assert!(
        text.contains(
            "subscription `asks`: publish layer `Mark` needs headers, and the publisher of \
             its replies writes no headers to `receipts`."
        ),
        "{text}"
    );
    drop(line);
    Ok(())
}
