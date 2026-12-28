//! Handlers with their own type and const parameters: the mount site names them, so one handler
//! serves several sets of static adapters.

use std::convert::Infallible;
use std::future::ready;
use std::marker::PhantomData;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use ruststream::codec::{CborCodec, Codec, JsonCodec};
use ruststream::memory::prelude::*;
use ruststream::memory::{MemoryMessage, MemoryPublisher};
use ruststream::testing::TestApp;
use ruststream::{BuildContext, ContextField};

use crate::priority_broker::{PriorityOptions, PriorityPublish};

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Key {
    key: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "receipts")]
struct Receipt {
    stored: usize,
}

/// Where a service keeps what it received.
trait Storage: Clone + Send + Sync + 'static {
    fn put(&self, key: &str) -> impl Future<Output = Result<usize, ()>> + Send;
}

/// What a storage may say about itself; only some handlers ask.
trait Describe {
    fn describe(&self) -> HandlerOutcome;
}

/// The service's adapters, and the constants that come with them.
trait Ports: Clone + Send + Sync + 'static {
    type Storage: Storage;
    /// Why these adapters turn a note down.
    type Error: Send + 'static;
    const DEST: &'static str;
    /// The longest payload these adapters take.
    const LIMIT: usize;
    /// The per-message settings of the publisher they are mounted over.
    type Options: Send + Sync + 'static;
    /// The codec their responses are read with.
    type Codec: Codec + Default;

    fn options() -> Option<Self::Options>;
    fn accepted() -> Result<(), Self::Error>;
}

/// An adapter set that stores.
#[derive(Clone)]
struct Production;

/// An adapter set whose storage is down.
#[derive(Clone)]
struct Down;

impl Storage for Production {
    fn put(&self, key: &str) -> impl Future<Output = Result<usize, ()>> + Send {
        ready(Ok(key.len()))
    }
}

impl Storage for Down {
    fn put(&self, _: &str) -> impl Future<Output = Result<usize, ()>> + Send {
        ready(Err(()))
    }
}

impl Describe for Production {
    fn describe(&self) -> HandlerOutcome {
        HandlerOutcome::ack()
    }
}

impl Describe for Down {
    fn describe(&self) -> HandlerOutcome {
        HandlerOutcome::drop()
    }
}

impl Ports for Production {
    type Storage = Self;
    type Error = Infallible;
    const DEST: &'static str = "stamped.production";
    const LIMIT: usize = 1024;
    type Options = ();
    type Codec = JsonCodec;

    fn options() -> Option<()> {
        None
    }

    fn accepted() -> Result<(), Infallible> {
        Ok(())
    }
}

impl Ports for Down {
    type Storage = Self;
    type Error = ();
    const DEST: &'static str = "stamped.down";
    const LIMIT: usize = 1;
    type Options = PriorityOptions;
    type Codec = CborCodec;

    fn options() -> Option<PriorityOptions> {
        Some(PriorityOptions {
            priority: Some(7),
            ttl: None,
        })
    }

    fn accepted() -> Result<(), ()> {
        Err(())
    }
}

#[derive(Clone)]
struct Split<P: Ports> {
    storage: Arc<P::Storage>,
}

struct AppState<P: Ports> {
    split: Split<P>,
}

impl<P: Ports> FromRef<AppState<P>> for Split<P> {
    fn from_ref(state: &AppState<P>) -> Self {
        state.split.clone()
    }
}

fn state<P: Ports>(storage: P::Storage) -> AppState<P> {
    AppState {
        split: Split {
            storage: Arc::new(storage),
        },
    }
}

#[subscriber("generic.split")]
async fn split<P: Ports>(key: &Key, State(service): State<Split<P>>) -> HandlerOutcome {
    match service.storage.put(&key.key).await {
        Ok(_) => HandlerOutcome::ack(),
        Err(()) => HandlerOutcome::drop(),
    }
}

fn split_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-split", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(split::<P>.workers(nonzero!(2)))
        })
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn deliver(app: impl App, to: &str, expected: HandlerOutcome) {
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to(to)
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber(to)
        .assert_called_once()
        .settled(expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_handler_settles_by_the_adapters_it_is_mounted_with() {
    deliver(
        split_app::<Production>(Production),
        "generic.split",
        HandlerOutcome::ack(),
    )
    .await;
    deliver(
        split_app::<Down>(Down),
        "generic.split",
        HandlerOutcome::drop(),
    )
    .await;
}

/// The body needs the bound only the `where` clause states.
#[subscriber("generic.described")]
async fn described<P>(_key: &Key, State(service): State<Split<P>>) -> HandlerOutcome
where
    P: Ports,
    P::Storage: Describe,
{
    service.storage.describe()
}

fn described_app<P>(storage: P::Storage) -> impl App
where
    P: Ports,
    P::Storage: Describe,
{
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-described", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| b.include(described::<P>))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_where_clause_stays_on_the_handler() {
    deliver(
        described_app::<Down>(Down),
        "generic.described",
        HandlerOutcome::drop(),
    )
    .await;
}

#[subscriber("generic.limited", workers(N))]
async fn limited<const N: usize>(key: &Key) -> HandlerOutcome {
    if key.key.len() > N {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

fn limited_app<const N: usize>() -> impl App {
    RustStream::new(AppInfo::new("generic-limited", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(limited::<N>))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_const_parameter_decides_the_outcome() {
    deliver(limited_app::<4>(), "generic.limited", HandlerOutcome::ack()).await;
    deliver(
        limited_app::<3>(),
        "generic.limited",
        HandlerOutcome::drop(),
    )
    .await;
}

/// The slot's destination comes from the adapters, through a capability generic over them.
trait Destined<P: Ports> {
    fn destination(&self) -> &'static str {
        P::DEST
    }
}

impl<P: Ports> Destined<P> for MemoryPublisher {}

impl<P: Ports, M, W: Destined<P>, E, Pipe, Body> Destined<P> for Slot<M, W, E, Pipe, Body> {}

#[derive(OutSlot)]
#[publishes(Key)]
struct Stamped;

#[subscriber("generic.stamp")]
async fn stamp<P: Ports>(
    key: &Key,
    Out(out): Out<impl Publisher + Destined<P>, Stamped>,
) -> HandlerOutcome {
    let dest = Destined::<P>::destination(out);
    if out.message(key).to(dest).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

fn stamp_app<P: Ports>() -> impl App {
    RustStream::new(AppInfo::new("generic-stamp", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(stamp::<P>).out(Stamped, Publish)
    })
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn stamped<P: Ports>() {
    let tb = TestApp::start(stamp_app::<P>())
        .await
        .expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.stamp")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .published::<Key>(P::DEST)
        .assert_called_once();
    tb.out::<Stamped>().assert_called_once();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_is_bounded_by_a_parameter() {
    stamped::<Production>().await;
    stamped::<Down>().await;
}

#[subscriber("generic.ask", reply("generic.answers"))]
async fn answer<P: Ports>(key: &Key, State(service): State<Split<P>>) -> Receipt {
    Receipt {
        stored: service.storage.put(&key.key).await.unwrap_or(0),
    }
}

fn answer_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-answer", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(answer::<P>).out_reply(Publish)
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_handler_replies() {
    let tb = TestApp::start(answer_app::<Production>(Production))
        .await
        .expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.ask")
        .publish()
        .await
        .expect("publish");
    assert_eq!(
        tb.broker::<MemoryBroker>()
            .published::<Receipt>("receipts")
            .assert_called_once()
            .decoded(),
        [Receipt { stored: 4 }],
        "the reply comes from the mounted storage"
    );
}

#[subscriber("generic.batch")]
async fn batched<P: Ports>(
    keys: &[Key],
    State(service): State<Split<P>>,
    Out(out): Out<impl Publisher, Stamped>,
) -> HandlerOutcome {
    for key in keys {
        if service.storage.put(&key.key).await.is_err()
            || out.message(key).to(P::DEST).publish().await.is_err()
        {
            return HandlerOutcome::drop();
        }
    }
    HandlerOutcome::ack()
}

fn batch_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-batch", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(batched::<P>.batch(nonzero!(2)))
                .out(Stamped, Publish)
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_batch_handler_publishes_through_its_slot() {
    let tb = TestApp::start(batch_app::<Production>(Production))
        .await
        .expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.batch")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .published::<Key>(Production::DEST)
        .assert_called_once();
}

fn routed_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-routed", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(Router::new().include(split::<P>))
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_handler_mounts_on_a_router() {
    deliver(
        routed_app::<Down>(Down),
        "generic.split",
        HandlerOutcome::drop(),
    )
    .await;
}

/// The context names the state the body reads.
#[subscriber("generic.context")]
async fn read_state<P: Ports>(key: &Key, ctx: &mut Context<'_, (), AppState<P>>) -> HandlerOutcome {
    match ctx.state().split.storage.put(&key.key).await {
        Ok(_) => HandlerOutcome::ack(),
        Err(()) => HandlerOutcome::drop(),
    }
}

fn context_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-context", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| b.include(read_state::<P>))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_context_names_a_generic_state() {
    deliver(
        context_app::<Down>(Down),
        "generic.context",
        HandlerOutcome::drop(),
    )
    .await;
}

/// The reply's name comes from the adapters.
#[subscriber("generic.note", reply(P::DEST))]
async fn noted<P: Ports>(key: &Key) -> Key {
    Key {
        key: key.key.to_uppercase(),
    }
}

/// The error of the return type comes from the adapters.
#[subscriber("generic.pass")]
async fn pass_on<P: Ports>(
    key: &Key,
    Out(out): Out<impl Publisher, Stamped>,
) -> Result<(), P::Error> {
    if out.message(key).to(P::DEST).publish().await.is_ok() {
        return P::accepted();
    }
    Ok(())
}

fn noted_app<P: Ports>() -> impl App {
    RustStream::new(AppInfo::new("generic-note", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(noted::<P>)
            .out_reply(Publish)
            .include(pass_on::<P>)
            .out(Stamped, Publish)
    })
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn passed<P: Ports>(expected: HandlerOutcome) {
    let tb = TestApp::start(noted_app::<P>())
        .await
        .expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.pass")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber("generic.pass")
        .assert_called_once()
        .settled(expected);
    tb.out::<Stamped>().assert_called_once();

    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.note")
        .publish()
        .await
        .expect("publish");
    let published = tb.broker::<MemoryBroker>().published::<Key>(P::DEST);
    assert_eq!(
        published.assert_called(2).decoded()[1],
        Key { key: "CLIP".into() },
        "the reply follows the parameter's name"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reply_name_and_the_error_come_from_a_parameter() {
    passed::<Production>(HandlerOutcome::ack()).await;
    passed::<Down>(HandlerOutcome::drop()).await;
}

/// An extractor of the service's own, generic over the adapters it asks.
struct Stored<P>(PhantomData<fn() -> P>);

impl<P: Ports, C: Send> FromContext<C, AppState<P>> for Stored<P> {
    type Rejection = HandlerOutcome;

    async fn from_context(ctx: &mut Context<'_, C, AppState<P>>) -> Result<Self, HandlerOutcome> {
        let put = ctx.state().split.storage.put("probe").await;
        put.map(|_| Self(PhantomData))
            .map_err(|()| HandlerOutcome::drop())
    }
}

#[subscriber("generic.extracted")]
async fn extracted<P: Ports>(_key: &Key, _stored: Stored<P>) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn extracted_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-extracted", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| b.include(extracted::<P>))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_extractor_of_the_service_is_generic_over_the_adapters() {
    deliver(
        extracted_app::<Production>(Production),
        "generic.extracted",
        HandlerOutcome::ack(),
    )
    .await;
    deliver(
        extracted_app::<Down>(Down),
        "generic.extracted",
        HandlerOutcome::drop(),
    )
    .await;
}

/// The delivery's context: the length of its payload.
struct Meta {
    payload_len: usize,
}

impl BuildContext<MemoryMessage> for Meta {
    fn build(msg: &MemoryMessage) -> Self {
        Self {
            payload_len: msg.payload().len(),
        }
    }
}

/// A context key whose value depends on the adapters.
struct Fits<P>(PhantomData<fn() -> P>);

impl<P> Default for Fits<P> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<P: Ports> ContextField for Fits<P> {
    type Context = Meta;
    type Value = bool;

    fn read(self, src: &Meta) -> bool {
        src.payload_len <= P::LIMIT
    }
}

#[subscriber("generic.fits")]
async fn sized<P: Ports>(_key: &Key, Ctx(fits): Ctx<Fits<P>>) -> HandlerOutcome {
    if fits {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

fn sized_app<P: Ports>() -> impl App {
    RustStream::new(AppInfo::new("generic-fits", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(sized::<P>))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_context_key_is_generic_over_the_adapters() {
    deliver(
        sized_app::<Production>(),
        "generic.fits",
        HandlerOutcome::ack(),
    )
    .await;
    deliver(sized_app::<Down>(), "generic.fits", HandlerOutcome::drop()).await;
}

#[subscriber("generic.options")]
async fn adjusted<P: Ports>(
    key: &Key,
    Out(out): Out<impl Publisher<Options = P::Options>, Stamped>,
) -> HandlerOutcome {
    let mut message = out.message(key).to(P::DEST);
    *message.options_mut() = P::options();
    if message.publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The `priority` header the one message `app` published to `dest` arrived with.
// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn priority_sent(app: impl App, dest: &str) -> Option<String> {
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.options")
        .publish()
        .await
        .expect("publish");
    let published = tb.broker::<MemoryBroker>().published::<Key>(dest);
    let sent = published.messages();
    assert_eq!(sent.len(), 1, "one publish to {dest}");
    sent[0].headers().get_str("priority").map(str::to_owned)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_takes_the_settings_of_the_adapters() {
    let production = RustStream::new(AppInfo::new("generic-options", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(adjusted::<Production>).out(Stamped, Publish)
        });
    let down = RustStream::new(AppInfo::new("generic-options", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(adjusted::<Down>)
                .out(Stamped, PriorityPublish::default().priority(1))
        },
    );

    assert_eq!(priority_sent(production, Production::DEST).await, None);
    assert_eq!(priority_sent(down, Down::DEST).await.as_deref(), Some("7"));
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Quote {
    price: usize,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "generic.quotes", response = Quote)]
struct QuoteRequest {
    key: String,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

#[subscriber("generic.quotes", reply("generic.unrouted"))]
async fn quote(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.key.len(),
    }
}

#[subscriber("generic.price")]
async fn price<P: Ports>(
    key: &Key,
    Out(pricing): Out<impl Requester<P::Codec>, Pricing>,
) -> HandlerOutcome {
    let request = QuoteRequest {
        key: key.key.clone(),
    };
    let Ok(sent) = pricing.message(&request).request().await else {
        return HandlerOutcome::retry();
    };
    match sent.response().await {
        Ok(quote) if quote.price == key.key.len() => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_reads_responses_with_the_codec_of_the_adapters() {
    let production = RustStream::new(AppInfo::new("generic-price", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(price::<Production>)
                .out(Pricing, Request)
                .include(quote)
                .out_reply(Publish)
                .transform(ToRequester)
        },
    );
    let down = RustStream::new(AppInfo::new("generic-price", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(price::<Down>)
                .out(Pricing, Request)
                .response_codec(CborCodec)
                .include(quote)
                .out_reply(Publish)
                .codec(CborCodec)
                .transform(ToRequester)
        },
    );
    deliver(production, "generic.price", HandlerOutcome::ack()).await;
    deliver(down, "generic.price", HandlerOutcome::ack()).await;
}

/// The slot a second copy of a key leaves through.
#[derive(OutSlot)]
#[publishes(Key)]
struct Mirrored;

/// Where the second slot publishes.
const MIRROR: &str = "generic.mirrored";

#[subscriber("generic.paired")]
async fn paired<P: Ports>(
    key: &Key,
    State(service): State<Split<P>>,
    Out(first): Out<impl Publisher<Options = P::Options>, Stamped>,
    Out(second): Out<impl Publisher, Mirrored>,
) -> HandlerOutcome {
    let mut message = first.message(key).to(P::DEST);
    *message.options_mut() = P::options();
    if message.publish().await.is_err() || second.message(key).to(MIRROR).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    match service.storage.put(&key.key).await {
        Ok(_) => HandlerOutcome::ack(),
        Err(()) => HandlerOutcome::drop(),
    }
}

/// Delivers one key to `paired` and returns the `priority` header its bounded slot sent.
// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn pair_delivered(app: impl App, dest: &str, expected: HandlerOutcome) -> Option<String> {
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.paired")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber("generic.paired")
        .assert_called_once()
        .settled(expected);
    tb.broker::<MemoryBroker>()
        .published::<Key>(MIRROR)
        .assert_called_once()
        .with(&Key { key: "clip".into() });
    let published = tb.broker::<MemoryBroker>().published::<Key>(dest);
    let called = published.assert_called_once();
    let sent = called.messages();
    sent[0].headers().get_str("priority").map(str::to_owned)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_handler_takes_two_slots_and_a_state() {
    let storage = state::<Production>(Production);
    let production = RustStream::new(AppInfo::new("generic-paired", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(storage))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(paired::<Production>)
                .out(Stamped, Publish)
                .out(Mirrored, Publish)
        });
    let storage = state::<Down>(Down);
    let down = RustStream::new(AppInfo::new("generic-paired", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(storage))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(paired::<Down>)
                .out(Stamped, PriorityPublish::default().priority(1))
                .out(Mirrored, Publish)
        });

    let sent = pair_delivered(production, Production::DEST, HandlerOutcome::ack()).await;
    assert_eq!(sent, None, "these adapters set no priority");
    let sent = pair_delivered(down, Down::DEST, HandlerOutcome::drop()).await;
    assert_eq!(sent.as_deref(), Some("7"), "the adapters' own priority");
}

#[subscriber("generic.bulk", reply)]
async fn bulk<P: Ports>(
    keys: &[Key],
    State(service): State<Split<P>>,
    Out(first): Out<impl Publisher, Stamped>,
    Out(second): Out<impl Publisher, Mirrored>,
) -> Result<Vec<Receipt>, HandlerOutcome> {
    let mut receipts = Vec::new();
    for key in keys {
        if first.message(key).to(P::DEST).publish().await.is_err()
            || second.message(key).to(MIRROR).publish().await.is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        match service.storage.put(&key.key).await {
            Ok(stored) => receipts.push(Receipt { stored }),
            Err(()) => return Err(HandlerOutcome::drop()),
        }
    }
    Ok(receipts)
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn bulked<P: Ports>(storage: P::Storage, expected: HandlerOutcome, receipts: &[Receipt]) {
    let state = state::<P>(storage);
    let app = RustStream::new(AppInfo::new("generic-bulk", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(bulk::<P>.batch(nonzero!(2)))
                .out_reply(Publish)
                .out(Stamped, Publish)
                .out(Mirrored, Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.bulk")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber("generic.bulk")
        .assert_called_once()
        .settled(expected);
    for dest in [P::DEST, MIRROR] {
        tb.broker::<MemoryBroker>()
            .published::<Key>(dest)
            .assert_called_once();
    }
    let published = tb.broker::<MemoryBroker>().published::<Receipt>("receipts");
    assert_eq!(published.decoded(), receipts, "one receipt per key stored");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_batch_handler_replies_and_publishes_through_two_slots() {
    bulked::<Production>(Production, HandlerOutcome::ack(), &[Receipt { stored: 4 }]).await;
    bulked::<Down>(Down, HandlerOutcome::drop(), &[]).await;
}

/// A key as its bytes, borrowed from the delivery.
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

/// The bytes a frame is published as.
#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

#[subscriber("generic.framed")]
async fn framed<P: Ports>(
    frame: &Frame<'_>,
    State(service): State<Split<P>>,
    Out(out): Out<impl Publisher, Stamped>,
) -> HandlerOutcome {
    let key = Key {
        key: String::from_utf8_lossy(frame.0).into_owned(),
    };
    if out.message(&key).to(P::DEST).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    match service.storage.put(&key.key).await {
        Ok(_) => HandlerOutcome::ack(),
        Err(()) => HandlerOutcome::drop(),
    }
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn framed_as<P: Ports>(storage: P::Storage, expected: HandlerOutcome) {
    let state = state::<P>(storage);
    let app = RustStream::new(AppInfo::new("generic-framed", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(framed::<P>).out(Stamped, Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Raw(b"clip".to_vec()))
        .to("generic.framed")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber("generic.framed")
        .assert_called_once()
        .settled(expected);
    tb.broker::<MemoryBroker>()
        .published::<Key>(P::DEST)
        .assert_called_once()
        .with(&Key { key: "clip".into() });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_handler_borrows_its_input() {
    framed_as::<Production>(Production, HandlerOutcome::ack()).await;
    framed_as::<Down>(Down, HandlerOutcome::drop()).await;
}

#[subscriber("generic.bounded")]
async fn bounded<P: Ports, const N: usize>(
    key: &Key,
    ctx: &mut Context<'_, (), AppState<P>>,
    Out(out): Out<impl Publisher, Stamped>,
) -> HandlerOutcome {
    if key.key.len() > N {
        return HandlerOutcome::drop();
    }
    if out.message(key).to(P::DEST).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    match ctx.state().split.storage.put(&key.key).await {
        Ok(_) => HandlerOutcome::ack(),
        Err(()) => HandlerOutcome::drop(),
    }
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn bounded_as<const N: usize>(expected: HandlerOutcome, published: usize) {
    let state = state::<Production>(Production);
    let app = RustStream::new(AppInfo::new("generic-bounded", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(bounded::<Production, N>).out(Stamped, Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Key { key: "clip".into() })
        .to("generic.bounded")
        .publish()
        .await
        .expect("publish");
    tb.broker::<MemoryBroker>()
        .subscriber("generic.bounded")
        .assert_called_once()
        .settled(expected);
    tb.broker::<MemoryBroker>()
        .published::<Key>(Production::DEST)
        .assert_called(published);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_type_and_a_const_parameter_with_a_slot_and_a_named_state() {
    bounded_as::<4>(HandlerOutcome::ack(), 1).await;
    bounded_as::<3>(HandlerOutcome::drop(), 0).await;
}

/// The routes of a service module: the caller picks the adapters and includes what comes back.
fn routes<P: Ports>() -> impl RouterDef<MemoryBroker, AppState<P>> {
    Router::new().include(split::<P>)
}

fn returned_app<P: Ports>(storage: P::Storage) -> impl App {
    let state = state::<P>(storage);
    RustStream::new(AppInfo::new("generic-returned", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(MemoryBroker::new(), |b| b.include_router(routes::<P>()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returned_router_mounts_a_generic_handler_over_a_generic_state() {
    deliver(
        returned_app::<Production>(Production),
        "generic.split",
        HandlerOutcome::ack(),
    )
    .await;
    deliver(
        returned_app::<Down>(Down),
        "generic.split",
        HandlerOutcome::drop(),
    )
    .await;
}
