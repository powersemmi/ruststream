//! Publish layers of a local router on the embedded runner: every publish an app makes runs the
//! layers of the chain it was registered on, and a layer that refuses one fails that publish.
//!
//! The driver task publishes on the local bus, moves embassy-time's mock clock and reads what
//! each destination received: a layer signs the `seen` header with its letter, so the header of a
//! message spells the layers it ran, in the order they ran.

// A thread-mode embassy task is never sent anywhere, and the app holds a bus that is not `Send`.
#![allow(clippy::future_not_send)]

#[path = "support/bare.rs"]
mod bare;
mod support;

use core::cell::Cell;
use core::error::Error;
use core::mem;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::sync::Mutex;

use bare::BarePublish;
use embassy_executor::Spawner;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryError, LocalMemoryPublish,
    LocalMemoryPublisher, LocalMemorySource,
};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, ContextKind, EmbeddedApp, Failures,
    HandlerOutcome, MountSteps, Mounts, Out, Outgoing, PipelinePublishError, PublishLayer,
    PublishNext, PublishPipeline, PublishTransform, Reads, Router, SubscriberSettings,
};
use ruststream::{
    Deserialized, FromFramework, HeaderMap, OutSlot, Outgoing, OutgoingFor, PairError,
    PublishMessageError, PublishOutcome, PublishPolicy, Publisher, Serialized, nonzero, subscriber,
};
use serde::Serialize;
use static_cell::StaticCell;
use support::{advance, passed, publish, run, settle};

/// The delay the retries ask for.
const LATER: Duration = Duration::from_secs(5);

/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// What each destination received: its name and the letters of the layers it ran.
static SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn saw(what: String) {
    SEEN.lock().expect("the log").push(what);
}

/// Signs what it wraps with its letter.
#[derive(Clone)]
struct Sign(char);

impl PublishLayer for Sign {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut seen = out.headers().get_str("seen").unwrap_or_default().to_owned();
        seen.push(self.0);
        out.headers_mut().insert("seen", seen);
        next.run(out).await
    }
}

/// Appends `!` to the payload, writing no header.
#[derive(Clone)]
struct Frame;

impl BarePublishLayer for Frame {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.payload_mut().extend_from_slice(b"!");
        next.run(out).await
    }
}

/// The mark [`Frame`] left on a delivery, as the log spells it.
fn frame(job: &Job<'_>) -> &'static str {
    if job.0.ends_with(b"!") { "!" } else { "" }
}

/// Refuses every publish to a destination ending in `.refused`.
#[derive(Clone)]
struct Refuse;

impl PublishLayer for Refuse {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name().ends_with(".refused") {
            return Err("refused".into());
        }
        next.run(out).await
    }
}

/// The transform of the signed slot: it runs ahead of every layer.
#[derive(Clone)]
struct Stamp;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Stamp {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("seen", "T");
    }
}

/// A job as its bytes.
#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// A reply that carries its own bytes.
#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

/// A reply the codec encodes.
#[derive(Serialize, Outgoing)]
struct Receipt {
    bytes: usize,
}

/// One element of a batch reply.
#[derive(Serialize, Outgoing)]
#[outgoing(name = "bus/batch-receipts")]
struct BatchReceipt {
    bytes: usize,
}

/// The bus publisher with a header of its own on every message.
#[derive(Clone)]
struct Based(LocalMemoryPublisher<4>, HeaderMap);

type Form = <LocalMemoryPublisher<4> as Publisher>::Payload;

impl Publisher for Based {
    type Payload = Form;
    type Error = LocalMemoryError;
    type Options = ();

    fn base_headers(&self) -> Option<&HeaderMap> {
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

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for BasedPublish {
    type Live = Based;

    async fn pair(self, connected: &ConnectedLocalMemoryBroker<4>) -> Result<Based, PairError> {
        let mut base = HeaderMap::new();
        base.insert("tenant", "acme");
        Ok(Based(LocalMemoryPublish.pair(connected).await?, base))
    }
}

/// [`Based`] over queues whose `bare.` names have no headers: it refuses a message with some there.
#[derive(Clone)]
struct Selective(Based);

impl Publisher for Selective {
    type Payload = Form;
    type Error = LocalMemoryError;
    type Options = ();

    fn base_headers(&self) -> Option<&HeaderMap> {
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

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for SelectivePublish {
    type Live = Selective;

    async fn pair(self, connected: &ConnectedLocalMemoryBroker<4>) -> Result<Selective, PairError> {
        Ok(Selective(BasedPublish.pair(connected).await?))
    }
}

#[derive(Outgoing, Serialized)]
#[outgoing(name = "bare.slot")]
struct BareSent(Vec<u8>);

#[derive(OutSlot)]
#[publishes(BareSent)]
struct Selected;

#[subscriber(LocalMemorySource::new("bus/selected"), reply("bare.selected"))]
async fn answer_selected(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

#[subscriber(LocalMemorySource::new("bus/selected-slot"))]
async fn forward_selected(
    job: &Job<'_>,
    Out(out): Out<impl Publisher, Selected>,
) -> HandlerOutcome {
    match out.message(&BareSent(job.0.to_vec())).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

/// What the slots send.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "bus/slot")]
struct Sent(Vec<u8>);

/// What the slot's handler sends to a destination the layers refuse.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "bus/slot.refused")]
struct Unsendable(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Sent, Unsendable)]
struct Forwarded;

#[derive(OutSlot)]
#[publishes(Sent)]
struct Stamped;

#[derive(OutSlot)]
#[publishes(Sent)]
struct Inner;

#[subscriber(LocalMemorySource::new("bus/raw"), reply("bus/raw-receipts"))]
async fn answer_raw(job: &Job<'_>) -> Raw {
    Raw(job.0.to_vec())
}

#[subscriber(
    LocalMemorySource::new("bus/raw-refused"),
    reply("bus/raw-receipts.refused")
)]
async fn answer_raw_refused(job: &Job<'_>) -> Raw {
    saw("the refused raw reply was made".to_owned());
    Raw(job.0.to_vec())
}

#[subscriber(LocalMemorySource::new("bus/based"), reply("bus/based-receipts"))]
async fn answer_based(job: &Job<'_>) -> Raw {
    Raw(job.0.to_vec())
}

#[subscriber(
    LocalMemorySource::new("bus/inner-raw"),
    reply("bus/inner-raw-receipts")
)]
async fn answer_inner_raw(job: &Job<'_>) -> Raw {
    Raw(job.0.to_vec())
}

#[subscriber(LocalMemorySource::new("bus/coded"), reply("bus/receipts"))]
async fn answer_coded(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

#[subscriber(LocalMemorySource::new("bus/batch"), reply)]
async fn answer_batch(jobs: &[Job<'_>]) -> Vec<BatchReceipt> {
    jobs.iter()
        .map(|job| BatchReceipt { bytes: job.0.len() })
        .collect()
}

#[subscriber(LocalMemorySource::new("bus/forward"))]
async fn forward(job: &Job<'_>, Out(out): Out<impl Publisher, Forwarded>) -> HandlerOutcome {
    if out.message(&Sent(job.0.to_vec())).publish().await.is_err() {
        saw("the slot publish failed".to_owned());
    }
    if out
        .message(&Unsendable(job.0.to_vec()))
        .publish()
        .await
        .is_err()
    {
        saw("the refused slot publish failed".to_owned());
    }
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("bus/stamped"))]
async fn forward_stamped(job: &Job<'_>, Out(out): Out<impl Publisher, Stamped>) -> HandlerOutcome {
    match out.message(&Sent(job.0.to_vec())).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber(LocalMemorySource::new("bus/inner-slot"))]
async fn forward_inner(job: &Job<'_>, Out(out): Out<impl Publisher, Inner>) -> HandlerOutcome {
    match out.message(&Sent(job.0.to_vec())).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::drop(),
    }
}

#[subscriber(LocalMemorySource::new("bus/inner"), reply("bus/inner-receipts"))]
async fn answer_inner(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

#[subscriber(
    LocalMemorySource::new("bus/reply-refused"),
    reply("bus/receipts.refused")
)]
async fn answer_refused(job: &Job<'_>) -> Receipt {
    saw("the refused reply was made".to_owned());
    Receipt { bytes: job.0.len() }
}

/// Retries a delivery once: the copy carries what the layers signed.
fn once_more(name: &str, job: &Job<'_>, seen: Option<&str>) -> HandlerOutcome {
    let Some(seen) = seen else {
        return HandlerOutcome::retry_after(LATER);
    };
    saw(format!("{name} {seen}{}", frame(job)));
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("bus/again"))]
async fn again(job: &Job<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    once_more("bus/again", job, ctx.headers().get_str("seen"))
}

#[subscriber(LocalMemorySource::new("bus/inner-again"))]
async fn inner_again(job: &Job<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    once_more("bus/inner-again", job, ctx.headers().get_str("seen"))
}

#[subscriber(LocalMemorySource::new("bus/named"))]
async fn name_copies(_job: &Job<'_>) -> HandlerOutcome {
    HandlerOutcome::retry_after(LATER)
}

/// Retries until the cap is spent: the count travels on the copies.
#[subscriber(LocalMemorySource::new("bus/spent"))]
async fn spent(_job: &Job<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
    saw(format!(
        "bus/spent {}",
        ctx.headers().get_str("seen").unwrap_or_default()
    ));
    HandlerOutcome::retry_after(LATER)
}

/// Whether the refused copy reported the layer's error.
static REPORTED: AtomicBool = AtomicBool::new(false);

#[subscriber(LocalMemorySource::new("bus/lost"))]
async fn lose(_job: &Job<'_>) -> HandlerOutcome {
    HandlerOutcome::retry_after(LATER).error(async move |failures: Failures| {
        for failed in failures {
            let (error, message) = failed.into_parts();
            saw(format!(
                "lost, seen {}",
                message.headers().get_str("seen").unwrap_or_default()
            ));
            REPORTED.store(error.is::<PipelinePublishError>(), Ordering::Relaxed);
        }
    })
}

/// Logs what a destination receives.
macro_rules! observer {
    ($($handler:ident => $name:literal),+ $(,)?) => {$(
        #[subscriber(LocalMemorySource::new($name))]
        async fn $handler(job: &Job<'_>, ctx: &mut Context<'_>) -> HandlerOutcome {
            saw(format!(
                "{} {}{}{}",
                $name,
                ctx.headers().get_str("seen").unwrap_or_default(),
                frame(job),
                ctx.headers().get_str("tenant").unwrap_or_default()
            ));
            HandlerOutcome::ack()
        }
    )+};
}

observer!(
    on_raw => "bus/raw-receipts",
    on_coded => "bus/receipts",
    on_batch => "bus/batch-receipts",
    on_slot => "bus/slot",
    on_inner => "bus/inner-receipts",
    on_named_copy => "bus/named.later",
    on_dead => "bus/dead",
    on_refused_copy => "bus/lost.refused",
    on_refused_reply => "bus/receipts.refused",
    on_refused_slot => "bus/slot.refused",
    on_frames_reply => "bus/frames-receipts",
    on_frames_copy => "bus/frames-copies",
    on_signed => "bus/signed-receipts",
    on_refused_raw => "bus/raw-receipts.refused",
    on_based => "bus/based-receipts",
    on_inner_raw => "bus/inner-raw-receipts",
    on_bare_raw => "bus/bare-raw-receipts",
    on_bare_selected => "bare.selected",
    on_bare_slot => "bare.slot",
);

#[ruststream::app(runtime = embassy)]
fn app(bus: Bus, framed: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new()
        .with_broker(bus, |b| {
            b.publish_layer(Refuse)
                .publish_layer(Sign('a'))
                .publish_layer(Sign('b'))
                .include(on_raw)
                .include(on_coded)
                .include(on_batch)
                .include(on_slot)
                .include(on_inner)
                .include(on_refused_reply)
                .include(on_refused_slot)
                .include(on_named_copy)
                .include(on_dead)
                .include(on_refused_copy)
                .include(on_refused_raw)
                .include(on_based)
                .include(on_inner_raw)
                .merge(
                    Router::local()
                        .publish_layer(Sign('i'))
                        .publish_layer(Frame)
                        .include(answer_inner)
                        .include(answer_inner_raw)
                        .include(forward_inner)
                        .out(Inner, LocalMemoryPublish)
                        .include(inner_again)
                        .retry_capacity::<1>(),
                )
                .include(forward)
                .out(Forwarded, LocalMemoryPublish)
                .include(forward_stamped)
                .out(Stamped, LocalMemoryPublish)
                .transform(Stamp)
                .include(answer_raw)
                .include(answer_raw_refused)
                .include(answer_based)
                .out_reply(BasedPublish)
                .include(answer_coded)
                .include(answer_batch.batch(nonzero!(4)))
                .include(answer_refused)
                .include(again)
                .retry_capacity::<1>()
                .include(name_copies)
                .out_retry(LocalMemoryPublish)
                .transform(Stamp)
                .to("bus/named.later")
                .retry_capacity::<1>()
                .include(spent)
                .max_attempts(nonzero!(2u32))
                .dead_letter("bus/dead")
                .retry_capacity::<1>()
                .include(lose)
                .out_retry(LocalMemoryPublish)
                .to("bus/lost.refused")
                .retry_capacity::<1>()
                .include(on_bare_selected)
                .include(on_bare_slot)
                .include(answer_selected)
                .out_reply(SelectivePublish)
                .include(forward_selected)
                .out(Selected, SelectivePublish)
        })
        // The way out beside a queue without headers: the chain keeps the layer that writes none,
        // and the layer that signs a header covers the merged router alone.
        .with_broker(framed, |b| {
            b.publish_layer(Frame)
                .include(answer_frames)
                .out_reply(BarePublish)
                .include(frames_again)
                .out_retry(BarePublish)
                .to("bus/frames-copies")
                .retry_capacity::<1>()
                .include(on_frames_reply)
                .include(on_frames_copy)
                .include(on_signed)
                .include(on_bare_raw)
                .merge(
                    Router::local()
                        .publish_layer(Sign('s'))
                        .include(answer_signed)
                        .include(answer_bare_raw)
                        .out_reply(BarePublish)
                        .build(),
                )
        })
}

#[subscriber(LocalMemorySource::new("bus/frames"), reply("bus/frames-receipts"))]
async fn answer_frames(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

#[subscriber(LocalMemorySource::new("bus/frames-again"))]
async fn frames_again(_job: &Job<'_>) -> HandlerOutcome {
    HandlerOutcome::retry_after(LATER)
}

#[subscriber(LocalMemorySource::new("bus/signed"), reply("bus/signed-receipts"))]
async fn answer_signed(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

#[subscriber(LocalMemorySource::new("bus/bare-raw"), reply("bus/bare-raw-receipts"))]
async fn answer_bare_raw(job: &Job<'_>) -> Raw {
    Raw(job.0.to_vec())
}

/// What the scenario keeps in statics.
struct Stand {
    bus: Bus,
    framed: Bus,
    done: Cell<bool>,
}

/// Publishes on `subject` and returns what arrived.
async fn after(bus: &Bus, subject: &str) -> Vec<String> {
    publish(bus, subject, b"job").await;
    settle().await;
    advance(LATER).await;
    mem::take(&mut *SEEN.lock().expect("the log"))
}

/// The cases of the queue without headers.
async fn check_framed(framed_bus: &Bus) {
    let cases: &[(&str, &str, &[&str])] = &[
        (
            "a reply to a queue without headers, framed",
            "bus/frames",
            &["bus/frames-receipts !"],
        ),
        (
            "a kept copy to a queue without headers, framed",
            "bus/frames-again",
            &["bus/frames-copies !"],
        ),
        (
            "a raw reply to a queue without headers, without the layer that signs one",
            "bus/bare-raw",
            &["bus/bare-raw-receipts !"],
        ),
        (
            "a reply of a merged router that signs a header",
            "bus/signed",
            &["bus/signed-receipts s!"],
        ),
    ];
    for &(what, subject, expected) in cases {
        assert_eq!(after(framed_bus, subject).await, expected, "{what}");
        passed(what);
    }
}

async fn check(spawner: Spawner, stand: &'static Stand) {
    spawner
        .spawn(app::task(stand.bus.clone(), stand.framed.clone()).expect("the app task is free"));
    settle().await;

    let cases: &[(&str, &str, &[&str])] = &[
        // Bytes the reply already holds pass the layers like an encoded reply.
        ("a raw reply", "bus/raw", &["bus/raw-receipts ba"]),
        (
            "a raw reply the layer refuses",
            "bus/raw-refused",
            &["the refused raw reply was made"],
        ),
        (
            "a raw reply of a merged router",
            "bus/inner-raw",
            &["bus/inner-raw-receipts iba!"],
        ),
        (
            "a raw reply through a publisher with base headers",
            "bus/based",
            &["bus/based-receipts baacme"],
        ),
        ("a codec reply", "bus/coded", &["bus/receipts ba"]),
        ("a batch reply", "bus/batch", &["bus/batch-receipts ba"]),
        (
            "an Out slot, one publish of it refused",
            "bus/forward",
            &["the refused slot publish failed", "bus/slot ba"],
        ),
        (
            "an Out slot with a transform of its own",
            "bus/stamped",
            &["bus/slot Tba"],
        ),
        (
            "an encoded reply to a name without headers, without the publisher's base",
            "bus/selected",
            &["bare.selected "],
        ),
        (
            "a slot publish to a name without headers, without the publisher's base",
            "bus/selected-slot",
            &["bare.slot "],
        ),
        (
            "a reply the layer refuses",
            "bus/reply-refused",
            &["the refused reply was made"],
        ),
        (
            "a reply of a merged router",
            "bus/inner",
            &["bus/inner-receipts iba!"],
        ),
        (
            "a slot of a merged router",
            "bus/inner-slot",
            &["bus/slot i!"],
        ),
        ("a kept retry copy", "bus/again", &["bus/again ba"]),
        (
            "a copy through out_retry, its transform ahead of the layers",
            "bus/named",
            &["bus/named.later Tba"],
        ),
        (
            "a capped copy and its dead letter, the layers run at each send",
            "bus/spent",
            &["bus/spent ", "bus/spent ba", "bus/dead baba"],
        ),
        (
            "a retry copy the layer refuses",
            "bus/lost",
            &["lost, seen ba"],
        ),
        (
            "a retry copy of a merged router",
            "bus/inner-again",
            &["bus/inner-again iba!"],
        ),
    ];
    for &(what, subject, expected) in cases {
        assert_eq!(after(&stand.bus, subject).await, expected, "{what}");
        passed(what);
    }
    check_framed(&stand.framed).await;
    assert!(
        REPORTED.load(Ordering::Relaxed),
        "a copy a layer refused reports a PipelinePublishError"
    );
    passed("a refused copy reports the pipeline's error");

    app::CONTROL.stop();
    settle().await;
}

#[embassy_executor::task]
async fn drive(spawner: Spawner, stand: &'static Stand) {
    check(spawner, stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        bus: Bus::new(),
        framed: Bus::new(),
        done: Cell::new(false),
    });
    run(
        |spawner: Spawner| {
            spawner.spawn(drive(spawner, stand).expect("the driver task is free"));
        },
        || stand.done.get(),
    );
}
