//! The constant headers of a publisher (`Publisher::base_headers`) go on a message only where its
//! destination keeps headers, for every publish of the framework.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::future::ready;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryPendingResponse, MemoryPublisher, MemoryRequester,
    RequestError as MemoryRequestError,
};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishContext, PublishLayer,
    PublishNext, PublishPipeline, for_batch,
};
use ruststream::testing::TestApp;
use ruststream::{Bare, FromFramework, OutgoingFor, PairError, PublishMessageError};
use ruststream::{PublishOutcome, Take};
use serde::Serialize;

use crate::common::{Order, Receipt};

pub(super) const REFUSED: &str = "this name takes no headers";

pub(super) fn keeps(destination: &str) -> bool {
    !destination.starts_with("bare.")
}

pub(super) fn tenant() -> HeaderMap {
    let mut base = HeaderMap::new();
    base.insert("tenant", "acme");
    base
}

/// Picks the envelope by the destination's name: `bare.` names have no headers, and a message that
/// carries some there is refused. Counts what it is asked.
#[derive(Clone)]
pub(super) struct Tenanted {
    pub(super) inner: MemoryPublisher,
    pub(super) base: Option<HeaderMap>,
    pub(super) asked: Arc<AtomicUsize>,
}

impl Publisher for Tenanted {
    type Payload = <MemoryPublisher as Publisher>::Payload;
    type Error = io::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Self::Payload> {
        if !keeps(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::Error::other(REFUSED)));
        }
        self.inner
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        self.base.as_ref()
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        keeps(destination)
    }
}

impl TransactionalPublisher for Tenanted {
    async fn begin_transaction(&self) -> Result<(), io::Error> {
        self.inner
            .begin_transaction()
            .await
            .map_err(io::Error::other)
    }

    async fn commit(&self) -> Result<(), io::Error> {
        self.inner.commit().await.map_err(io::Error::other)
    }

    async fn abort(&self) -> Result<(), io::Error> {
        self.inner.abort().await.map_err(io::Error::other)
    }
}

/// The policy of a [`Tenanted`] publisher, with or without constants.
#[derive(Clone)]
pub(super) struct TenantedPolicy {
    base: bool,
    asked: Arc<AtomicUsize>,
}

impl TenantedPolicy {
    pub(super) fn based(asked: &Arc<AtomicUsize>) -> Self {
        Self {
            base: true,
            asked: Arc::clone(asked),
        }
    }

    fn plain(asked: &Arc<AtomicUsize>) -> Self {
        Self {
            base: false,
            asked: Arc::clone(asked),
        }
    }
}

impl PublishPolicy<ConnectedMemoryBroker> for TenantedPolicy {
    type Live = Tenanted;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Tenanted, PairError>> {
        ready(Ok(Tenanted {
            inner: connected.publisher(),
            base: self.base.then(tenant),
            asked: self.asked,
        }))
    }
}

/// A requester with constants, counting what it is asked.
#[derive(Clone)]
struct Asker {
    inner: MemoryRequester,
    base: HeaderMap,
    asked: Arc<AtomicUsize>,
}

impl Publisher for Asker {
    type Payload = Take;
    type Error = MemoryRequestError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, MemoryRequestError, Take> {
        self.inner.send(msg, options, by).await
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        Some(&self.base)
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        keeps(destination)
    }
}

impl Requester for Asker {
    type Pending = MemoryPendingResponse;

    fn send_request(
        &self,
        msg: OutgoingFor<'_, Take>,
        options: Option<&()>,
        timeout: Option<Duration>,
        by: FromFramework,
    ) -> impl Future<Output = Result<MemoryPendingResponse, MemoryRequestError>> {
        self.inner.send_request(msg, options, timeout, by)
    }
}

struct AskerPolicy(Arc<AtomicUsize>);

impl PublishPolicy<ConnectedMemoryBroker> for AskerPolicy {
    type Live = Asker;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Asker, PairError>> {
        ready(Ok(Asker {
            inner: connected.requester(),
            base: tenant(),
            asked: self.0,
        }))
    }
}

/// Has no headers at all, and constants of its own.
#[derive(Clone)]
struct Headerless {
    inner: MemoryPublisher,
    base: HeaderMap,
    asked: Arc<AtomicUsize>,
}

impl Publisher for Headerless {
    type Payload = Bare<Take>;
    type Error = <MemoryPublisher as Publisher>::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Bare<Take>>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Bare<Take>> {
        self.inner.send(msg, options, by).await
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        Some(&self.base)
    }

    fn carries_headers(&self, _destination: &str) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        false
    }
}

struct HeaderlessPolicy(Arc<AtomicUsize>);

impl PublishPolicy<ConnectedMemoryBroker> for HeaderlessPolicy {
    type Live = Headerless;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Headerless, PairError>> {
        ready(Ok(Headerless {
            inner: connected.publisher(),
            base: tenant(),
            asked: self.0,
        }))
    }
}

/// Names the destination.
#[derive(Clone)]
struct Rename(&'static str);

impl<K: ContextKind, Options> PublishTransform<K, Options> for Rename {
    type Destination = Names;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.set_name(self.0);
    }
}

/// Writes a header.
#[derive(Clone)]
struct Tag;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Tag {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("x-tag", "yes");
    }
}

/// Reads the envelope, and writes nothing.
#[derive(Clone)]
struct ReadsEnvelope;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ReadsEnvelope {
    type Destination = Reads;

    fn reads_envelope(&self) -> bool {
        true
    }

    fn apply(
        &self,
        _out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        let _ = cx.carries_headers();
    }
}

/// A header layer.
#[derive(Clone)]
struct Origin;

impl PublishLayer for Origin {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("origin", "billing");
        next.run(out).await
    }
}

/// Moves a publish for a name ending in `.moving` to the given one.
#[derive(Clone)]
struct Move(&'static str);

impl BarePublishLayer for Move {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name().ends_with(".moving") {
            out.set_name(self.0);
        }
        next.run(out).await
    }
}

/// Bytes that are already the payload.
#[derive(Outgoing, Serialized)]
struct Export(Vec<u8>);

fn export_of(order: &Order) -> Export {
    Export(order.id.to_string().into_bytes())
}

#[derive(Serialize)]
struct Meta {
    order_id: u32,
}

#[subscriber("base.single.bare", reply("bare.base.single"))]
async fn single_bare(order: &Order) -> Order {
    order.clone()
}

#[subscriber("base.single.kept", reply("base.single"))]
async fn single_kept(order: &Order) -> Order {
    order.clone()
}

#[subscriber("base.batch.bare", reply("bare.base.batch"))]
async fn batch_bare(orders: &[Order]) -> Vec<Order> {
    orders.to_vec()
}

#[subscriber("base.batch.kept", reply("base.batch"))]
async fn batch_kept(orders: &[Order]) -> Vec<Order> {
    orders.to_vec()
}

#[subscriber("base.pair.bare", reply("bare.base.pair"))]
async fn pair_bare(order: &Order) -> Message<Meta, Order> {
    Message::new(Meta { order_id: order.id }, order.clone())
}

#[subscriber("base.ready.bare", reply("bare.base.ready"))]
async fn ready_bare(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("base.ready.kept", reply("base.ready"))]
async fn ready_kept(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("base.moving.encoded", reply("base.encoded.moving"))]
async fn moving_encoded(order: &Order) -> Order {
    order.clone()
}

#[subscriber("base.moving.ready", reply("base.ready.moving"))]
async fn moving_ready(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("base.moving.from_bare", reply("bare.base.encoded.moving"))]
async fn moving_from_bare(order: &Order) -> Order {
    order.clone()
}

#[subscriber("base.moving.ready_from_bare", reply("bare.base.ready.moving"))]
async fn moving_ready_from_bare(order: &Order) -> Export {
    export_of(order)
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Report;

/// The name the order's id picks.
fn target(order: &Order) -> &'static str {
    match order.id {
        1 => "bare.base.slot",
        2 => "base.slot",
        3 => "base.slot.moving",
        _ => "bare.base.slot.moving",
    }
}

#[subscriber("base.slot.in")]
async fn slot(order: &Order, Out(report): Out<impl Publisher, Report>) -> HandlerOutcome {
    if report
        .message(order)
        .to(target(order))
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

/// The call site writes a header of its own.
#[subscriber("base.call.in")]
async fn call(order: &Order, Out(report): Out<impl Publisher, Report>) -> HandlerOutcome {
    let mut own = HeaderMap::new();
    own.insert("tenant", "call");
    if report
        .message(order)
        .to(target(order))
        .with_headers(own)
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

#[derive(Serialize, Outgoing)]
#[outgoing(response = Receipt)]
struct Ask {
    id: u32,
}

#[derive(OutSlot)]
#[publishes(Ask)]
struct Quotes;

#[subscriber("base.ask.in")]
async fn ask(order: &Order, Out(quotes): Out<impl Requester, Quotes>) -> HandlerOutcome {
    let name = match order.id {
        1 => "bare.base.ask",
        2 => "base.ask",
        _ => "base.ask.moving",
    };
    let request = Ask { id: order.id };
    let sending = quotes
        .message(&request)
        .to(name)
        .timeout(Duration::from_millis(1))
        .request()
        .await;
    if let Ok(sent) = sending {
        let _ = sent.response().await;
    }
    HandlerOutcome::ack()
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Staged;

#[subscriber("base.scope.in")]
async fn scoped(
    order: &Order,
    Out(staged): Out<impl TransactionalPublisher, Staged>,
) -> HandlerOutcome {
    let name = if order.id == 1 {
        "bare.base.scope"
    } else {
        "base.scope"
    };
    let Ok(scope) = staged.begin().await else {
        return HandlerOutcome::drop();
    };
    if scope.message(order).to(name).publish().await.is_err() {
        let _ = scope.abort().await;
        return HandlerOutcome::drop();
    }
    if scope.commit().await.is_err() {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

pub(super) fn info() -> AppInfo {
    AppInfo::new("base-headers", "0.1.0")
}

pub(super) async fn deliver<S: Send + Sync + 'static>(tb: &TestApp<S>, to: &str, id: u32) {
    tb.message(&Order { id })
        .to(to)
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("settle failed");
}

/// The one message sent to `name`: its `tenant` header.
pub(super) fn tenant_at<S: Send + Sync + 'static>(tb: &TestApp<S>, name: &str) -> Option<String> {
    let published = tb.broker::<MemoryBroker>().published::<Order>(name);
    let published = published.assert_called_once();
    published.messages()[0]
        .headers()
        .get_str("tenant")
        .map(str::to_owned)
}

fn lost<S: Send + Sync + 'static>(tb: &TestApp<S>, name: &str) {
    tb.broker::<MemoryBroker>()
        .published::<Order>(name)
        .assert_called(0);
}

/// Delivers one order to `to` and reports how often the publisher was asked about a destination.
pub(super) async fn asked_by<S: Send + Sync + 'static>(
    tb: &TestApp<S>,
    asked: &AtomicUsize,
    to: &str,
    id: u32,
) -> usize {
    let before = asked.load(Ordering::SeqCst);
    deliver(tb, to, id).await;
    asked.load(Ordering::SeqCst) - before
}

pub(super) async fn started<App_: App>(app: App_) -> TestApp<App_::State> {
    TestApp::start(app).await.expect("startup failed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_reply_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(single_bare)
            .out(Reply, TenantedPolicy::based(&asked))
            .include(single_kept)
            .out(Reply, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.single.bare", 7).await;
    let kept = asked_by(&tb, &asked, "base.single.kept", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.single"), None);
    assert_eq!(tenant_at(&tb, "base.single").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_reply_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(batch_bare.batch(nonzero!(8)))
            .out(Reply, TenantedPolicy::based(&asked))
            .include(batch_kept.batch(nonzero!(8)))
            .out(Reply, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.batch.bare", 7).await;
    let kept = asked_by(&tb, &asked, "base.batch.kept", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.batch"), None);
    assert_eq!(tenant_at(&tb, "base.batch").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transactional_batch_reply_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(batch_bare.batch(nonzero!(8)))
            .out(Reply, TenantedPolicy::based(&asked))
            .transactional()
            .include(batch_kept.batch(nonzero!(8)))
            .out(Reply, TenantedPolicy::based(&asked))
            .transactional()
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.batch.bare", 7).await;
    let kept = asked_by(&tb, &asked, "base.batch.kept", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.batch"), None);
    assert_eq!(tenant_at(&tb, "base.batch").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_reply_is_asked_about_once() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(ready_bare)
            .out(Reply, TenantedPolicy::based(&asked))
            .include(ready_kept)
            .out(Reply, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.ready.bare", 7).await;
    let kept = asked_by(&tb, &asked, "base.ready.kept", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.ready"), None);
    assert_eq!(tenant_at(&tb, "base.ready").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_reply_under_a_header_layer_is_asked_about_once() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(ready_bare)
                .out(Reply, TenantedPolicy::based(&asked))
                .include(ready_kept)
                .out(Reply, TenantedPolicy::based(&asked))
        });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.ready.bare", 7).await;
    let kept = asked_by(&tb, &asked, "base.ready.kept", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.ready"), None);
    assert_eq!(tenant_at(&tb, "base.ready").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_publish_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(slot).out(Report, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.slot.in", 1).await;
    let kept = asked_by(&tb, &asked, "base.slot.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.slot"), None);
    assert_eq!(tenant_at(&tb, "base.slot").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_publish_under_a_header_layer_is_asked_about_by_each_stage() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(slot).out(Report, TenantedPolicy::based(&asked))
        });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.slot.in", 1).await;
    let kept = asked_by(&tb, &asked, "base.slot.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.slot"), None);
    assert_eq!(tenant_at(&tb, "base.slot").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [2, 2], "asked about destinations");
}

#[tokio::test(start_paused = true)]
async fn a_request_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::new(AtomicUsize::new(0));
    let policy = AskerPolicy(Arc::clone(&asked));
    let app = RustStream::new(info())
        .with_broker(MemoryBroker::new(), |b| b.include(ask).out(Quotes, policy));
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.ask.in", 1).await;
    let kept = asked_by(&tb, &asked, "base.ask.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.ask"), None);
    assert_eq!(tenant_at(&tb, "base.ask").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_in_a_transaction_scope_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(scoped).out(Staged, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.scope.in", 1).await;
    let kept = asked_by(&tb, &asked, "base.scope.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.scope"), None);
    assert_eq!(tenant_at(&tb, "base.scope").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_published_by_name_in_a_transaction_takes_the_constants_where_headers_are_kept() {
    let broker = MemoryBroker::new();
    let asked = Arc::new(AtomicUsize::new(0));
    let publisher = Tenanted {
        inner: broker.publisher(),
        base: Some(tenant()),
        asked: Arc::clone(&asked),
    };
    let app = RustStream::new(info()).with_broker(broker, |b| b.include(single_kept));
    let tb = started(app).await;
    let order = Order { id: 1 };

    let mut scope = publisher.begin().await.expect("begin");
    for name in ["bare.base.scope.value", "base.scope.value"] {
        scope.publish(name, &order).await.expect("delivered");
    }
    scope.commit().await.expect("commit");
    let mut owned = publisher.owned_transaction().await.expect("begin");
    for name in ["bare.base.owned.value", "base.owned.value"] {
        owned.publish(name, &order).await.expect("delivered");
    }
    owned.commit().await.expect("commit");
    tb.settle().await.expect("settle failed");

    assert_eq!(tenant_at(&tb, "bare.base.scope.value"), None);
    assert_eq!(tenant_at(&tb, "base.scope.value").as_deref(), Some("acme"));
    assert_eq!(tenant_at(&tb, "bare.base.owned.value"), None);
    assert_eq!(tenant_at(&tb, "base.owned.value").as_deref(), Some("acme"));
    assert_eq!(asked.load(Ordering::SeqCst), 4, "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_publisher_takes_the_constants_only_where_headers_are_kept() {
    let broker = MemoryBroker::new();
    let asked = Arc::new(AtomicUsize::new(0));
    let publisher = Tenanted {
        inner: broker.publisher(),
        base: Some(tenant()),
        asked: Arc::clone(&asked),
    };
    let placed = publisher.clone().refusal_capacity::<1>();
    let app = RustStream::new(info()).with_broker(broker, |b| b.include(single_kept));
    let tb = started(app).await;

    let mut asked_per_publish = Vec::new();
    for name in ["bare.base.builder", "base.builder"] {
        let before = asked.load(Ordering::SeqCst);
        publisher
            .message(&Order { id: 1 })
            .to(name)
            .publish()
            .await
            .expect("delivered");
        asked_per_publish.push(asked.load(Ordering::SeqCst) - before);
    }
    for name in ["bare.base.placed", "base.placed"] {
        placed
            .message(&Order { id: 1 })
            .to(name)
            .publish()
            .await
            .expect("delivered");
    }
    tb.settle().await.expect("settle failed");

    assert_eq!(tenant_at(&tb, "bare.base.placed"), None);
    assert_eq!(tenant_at(&tb, "base.placed").as_deref(), Some("acme"));
    assert_eq!(tenant_at(&tb, "bare.base.builder"), None);
    assert_eq!(tenant_at(&tb, "base.builder").as_deref(), Some("acme"));
    assert_eq!(asked_per_publish, [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_transform_renaming_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(moving_encoded)
            .out(Reply, TenantedPolicy::based(&asked))
            .transform(Rename("bare.base.renamed"))
    });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.moving.encoded", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.renamed"), None);
    assert_eq!([renamed], [2], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_transform_renaming_from_a_bare_name_lays_the_constants() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(moving_from_bare)
            .out(Reply, TenantedPolicy::based(&asked))
            .transform(Rename("base.renamed"))
    });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.moving.from_bare", 7).await;

    assert_eq!(tenant_at(&tb, "base.renamed").as_deref(), Some("acme"));
    assert_eq!([renamed], [2], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_transform_renaming_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(slot)
            .out(Report, TenantedPolicy::based(&asked))
            .transform(Rename("bare.base.slot.renamed"))
    });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.slot.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.slot.renamed"), None);
    assert_eq!([renamed], [3], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_transform_renaming_from_a_bare_name_lays_the_constants() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(slot)
            .out(Report, TenantedPolicy::based(&asked))
            .transform(Rename("base.slot.renamed"))
    });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.slot.in", 1).await;

    assert_eq!(tenant_at(&tb, "base.slot.renamed").as_deref(), Some("acme"));
    assert_eq!([renamed], [3], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_renaming_an_encoded_reply_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Move("bare.base.moved"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(moving_encoded)
                .out(Reply, TenantedPolicy::based(&asked))
        });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.moving.encoded", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.moved"), None);
    assert_eq!([renamed], [2], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_renaming_a_ready_reply_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Move("bare.base.moved"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(moving_ready)
                .out(Reply, TenantedPolicy::based(&asked))
        });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.moving.ready", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.moved"), None);
    assert_eq!([renamed], [2], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_renaming_a_slot_publish_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Move("bare.base.moved"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(slot).out(Report, TenantedPolicy::based(&asked))
        });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.slot.in", 3).await;

    assert_eq!(tenant_at(&tb, "bare.base.moved"), None);
    assert_eq!([renamed], [3], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_renaming_from_a_bare_name_lays_the_constants_on_every_publish() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Move("base.moved"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(moving_from_bare)
                .out(Reply, TenantedPolicy::based(&asked))
                .include(moving_ready_from_bare)
                .out(Reply, TenantedPolicy::based(&asked))
                .include(slot)
                .out(Report, TenantedPolicy::based(&asked))
        });
    let tb = started(app).await;

    let encoded = asked_by(&tb, &asked, "base.moving.from_bare", 7).await;
    let ready = asked_by(&tb, &asked, "base.moving.ready_from_bare", 7).await;
    let slot = asked_by(&tb, &asked, "base.slot.in", 4).await;

    let published = tb.broker::<MemoryBroker>().published::<Order>("base.moved");
    let published = published.assert_called(3);
    for message in published.messages() {
        assert_eq!(message.headers().get_str("tenant"), Some("acme"));
    }
    assert_eq!(
        [encoded, ready, slot],
        [2, 2, 3],
        "asked about destinations"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_of_the_call_site_is_refused_at_a_bare_name_and_wins_elsewhere() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(call).out(Report, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    deliver(&tb, "base.call.in", 1).await;
    deliver(&tb, "base.call.in", 2).await;

    lost(&tb, "bare.base.slot");
    assert_eq!(tenant_at(&tb, "base.slot").as_deref(), Some("call"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_of_a_typed_reply_or_a_transform_is_refused_at_a_bare_name() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(pair_bare)
            .out(Reply, TenantedPolicy::based(&asked))
            .include(single_bare)
            .out(Reply, TenantedPolicy::based(&asked))
            .transform(Tag)
    });
    let tb = started(app).await;

    deliver(&tb, "base.pair.bare", 7).await;
    deliver(&tb, "base.single.bare", 7).await;

    lost(&tb, "bare.base.pair");
    lost(&tb, "bare.base.single");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_a_transform_reads_the_envelope_of_is_asked_about_once() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(single_kept)
            .out(Reply, TenantedPolicy::based(&asked))
            .transform(ReadsEnvelope)
            .include(batch_kept.batch(nonzero!(8)))
            .out(Reply, TenantedPolicy::based(&asked))
            .batch_transform(for_batch(ReadsEnvelope))
    });
    let tb = started(app).await;

    let single = asked_by(&tb, &asked, "base.single.kept", 7).await;
    let batch = asked_by(&tb, &asked, "base.batch.kept", 7).await;

    assert_eq!(tenant_at(&tb, "base.single").as_deref(), Some("acme"));
    assert_eq!(tenant_at(&tb, "base.batch").as_deref(), Some("acme"));
    assert_eq!([single, batch], [1, 1], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_without_constants_is_not_asked_on_a_reply_or_a_slot() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(single_kept)
            .out(Reply, TenantedPolicy::plain(&asked))
            .include(slot)
            .out(Report, TenantedPolicy::plain(&asked))
    });
    let tb = started(app).await;

    let reply = asked_by(&tb, &asked, "base.single.kept", 7).await;
    let slot = asked_by(&tb, &asked, "base.slot.in", 2).await;
    assert_eq!([reply, slot], [0, 0], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_without_headers_is_never_asked_and_is_delivered() {
    let asked = Arc::new(AtomicUsize::new(0));
    let policy = HeaderlessPolicy(Arc::clone(&asked));
    let ready_policy = HeaderlessPolicy(Arc::clone(&asked));
    let slot_policy = HeaderlessPolicy(Arc::clone(&asked));
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(single_kept)
            .out(Reply, policy)
            .include(ready_kept)
            .out(Reply, ready_policy)
            .include(slot)
            .out(Report, slot_policy)
    });
    let tb = started(app).await;

    let encoded = asked_by(&tb, &asked, "base.single.kept", 7).await;
    let ready = asked_by(&tb, &asked, "base.ready.kept", 7).await;
    let slot = asked_by(&tb, &asked, "base.slot.in", 2).await;

    assert_eq!(tenant_at(&tb, "base.single"), None);
    assert_eq!(tenant_at(&tb, "base.ready"), None);
    assert_eq!(tenant_at(&tb, "base.slot"), None);
    assert_eq!(
        [encoded, ready, slot],
        [0, 0, 0],
        "asked about destinations"
    );
}

/// Reads and writes nothing, and so puts the slot on the transformed publish path.
#[derive(Clone)]
struct Untouched;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Untouched {
    type Destination = Reads;

    fn apply(&self, _out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_with_a_transform_under_a_header_layer_is_asked_about_by_each_stage() {
    let asked = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(slot)
                .out(Report, TenantedPolicy::based(&asked))
                .transform(Untouched)
        });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.slot.in", 1).await;
    let kept = asked_by(&tb, &asked, "base.slot.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.slot"), None);
    assert_eq!(tenant_at(&tb, "base.slot").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [3, 3], "asked about destinations");
}

#[tokio::test(start_paused = true)]
async fn a_layer_renaming_a_request_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::new(AtomicUsize::new(0));
    let policy = AskerPolicy(Arc::clone(&asked));
    let app = RustStream::new(info())
        .publish_layer(Move("bare.base.asked"))
        .with_broker(MemoryBroker::new(), |b| b.include(ask).out(Quotes, policy));
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.ask.in", 3).await;

    assert_eq!(tenant_at(&tb, "bare.base.asked"), None);
    assert_eq!([renamed], [3], "asked about destinations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_of_a_local_router_renamed_to_a_bare_name_takes_the_constants_off() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include_router(
            Router::local()
                .include(moving_encoded)
                .out_reply(TenantedPolicy::based(&asked))
                .transform(Rename("bare.base.local"))
                .build(),
        )
    });
    let tb = started(app).await;

    let renamed = asked_by(&tb, &asked, "base.moving.encoded", 7).await;

    assert_eq!(tenant_at(&tb, "bare.base.local"), None);
    assert_eq!([renamed], [2], "asked about destinations");
}

/// Notes the `tenant` header each message carries as it reaches the layer.
#[derive(Clone)]
struct Watch(Arc<Mutex<Vec<Option<String>>>>);

impl PublishLayer for Watch {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let tenant = out.headers().get_str("tenant").map(str::to_owned);
        self.0.lock().expect("watched").push(tenant);
        next.run(out).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layer_below_a_transform_sees_the_constants_of_the_name_the_transform_left() {
    let asked = Arc::default();
    let seen = Arc::default();
    let app = RustStream::new(info())
        .publish_layer(Watch(Arc::clone(&seen)))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(moving_from_bare)
                .out(Reply, TenantedPolicy::based(&asked))
                .transform(Rename("base.renamed"))
                .include(slot)
                .out(Report, TenantedPolicy::based(&asked))
                .transform(Rename("base.slot.renamed"))
        });
    let tb = started(app).await;

    deliver(&tb, "base.moving.from_bare", 7).await;
    deliver(&tb, "base.slot.in", 1).await;

    let acme = Some("acme".to_owned());
    assert_eq!(*seen.lock().expect("watched"), [acme.clone(), acme]);
}
