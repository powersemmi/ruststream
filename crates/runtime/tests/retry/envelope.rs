//! Retries over an envelope with no headers: the copy is the payload alone.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::future::ready;
use std::io;
use std::iter::once;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ruststream::diagnostics::TracingLogger;
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher, MemorySubscriber};
use ruststream::runtime::{Outgoing, PublishContext, RETRY_COUNT_HEADER};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, Bare, Counted, FromFramework, NamedCopies, OutgoingMessage, PairError,
    PublishMessageError, PublishOutcome, RedeliveryAddress, RedeliveryAddressed, Subscribe,
    SubscriptionSource, Take,
};

use crate::common::Order;
use crate::copied_queue::{Queue, ShapedSubscriber};
use crate::log_capture::Captured;

const DELAY: Duration = Duration::from_secs(5);

/// What the runtime warns when headers of a delivery stay behind.
const LEFT_BEHIND: &str = "headers stay behind";

const NO_ROOM: &str = "the queue has no room for headers";

/// A publisher whose envelope is the payload alone: a message with headers is refused.
#[derive(Clone)]
struct BareQueue(MemoryPublisher);

impl Publisher for BareQueue {
    type Payload = Bare<Take>;
    type Error = io::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Bare<Take>> {
        if !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::Error::other(NO_ROOM)));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }
}

#[derive(Clone, Copy, Default)]
struct BarePublish;

impl PublishPolicy<ConnectedMemoryBroker> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<BareQueue, PairError> {
        Ok(BareQueue(Publish.pair(connected).await?))
    }
}

/// A publisher that picks the envelope by name: a `bare.` name keeps no headers. Every message
/// it sends starts from a constant of its own.
#[derive(Clone)]
struct ByName(MemoryPublisher);

impl Publisher for ByName {
    type Payload = Take;
    type Error = io::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Take> {
        if !self.carries_headers(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::Error::other(NO_ROOM)));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        static BASE: OnceLock<HeaderMap> = OnceLock::new();
        Some(BASE.get_or_init(|| once(("origin", "by-name")).collect()))
    }

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }
}

#[derive(Clone, Copy, Default)]
struct ByNamePublish;

impl PublishPolicy<ConnectedMemoryBroker> for ByNamePublish {
    type Live = ByName;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<ByName, PairError> {
        Ok(ByName(Publish.pair(connected).await?))
    }
}

/// A queue whose broker counts its deliveries: the in-memory broker counts its own requeues and
/// delayed redeliveries.
#[derive(Clone)]
struct CountedQueue(&'static str);

impl CountedQueue {
    const fn new(name: &'static str) -> Self {
        Self(name)
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for CountedQueue {
    type Subscriber = MemorySubscriber;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        self.0
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, self.0).await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for CountedQueue {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.0)))
    }
}

/// A subscription over many destinations, so a transform may name the copies.
#[derive(Clone)]
struct ManyQueues {
    name: &'static str,
}

impl ManyQueues {
    const fn new(name: &'static str) -> Self {
        Self { name }
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for ManyQueues {
    type Subscriber = ShapedSubscriber<MemorySubscriber>;
    type Copies = NamedCopies;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<Self::Subscriber, MemoryError> {
        Ok(ShapedSubscriber(
            Subscribe::subscribe(connected, self.name).await?,
        ))
    }
}

/// Names every copy from the delivery, to a queue with no room for headers.
#[derive(Debug, Clone, Copy)]
struct ToBare;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ToBare {
    type Destination = Names;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        _cx: &PublishContext<'_, C>,
    ) {
        out.set_name("bare.envelope.named");
    }
}

#[subscriber(Queue { name: "envelope.bare.later" })]
async fn bare_later(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(CountedQueue::new("envelope.counted"))]
async fn counted(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(Queue { name: "bare.envelope.by-name" })]
async fn by_name_bare(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(Queue { name: "envelope.headered" })]
async fn headered(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(ManyQueues::new("envelope.many"))]
async fn named_per_delivery(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[derive(Clone, FromRef)]
struct Seen {
    before: Arc<AtomicBool>,
}

/// Asks for its first delivery again and settles the second.
#[subscriber(Queue { name: "envelope.requeued" })]
async fn requeued(_order: &Order, State(before): State<Arc<AtomicBool>>) -> HandlerOutcome {
    if before.swap(true, Ordering::SeqCst) {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::retry()
    }
}

/// An order's bytes as a client with headers of its own, or none, sends them.
#[derive(Outgoing, Serialized)]
struct Raw(Vec<u8>);

async fn send(tb: &TestApp<impl Send + Sync + 'static>, to: &str, id: u32, headers: HeaderMap) {
    tb.message(&Raw(format!(r#"{{"id":{id}}}"#).into_bytes()))
        .to(to)
        .with_headers(headers)
        .publish()
        .await
        .expect("publish");
}

fn tenant() -> HeaderMap {
    once(("tenant", "acme")).collect()
}

#[tokio::test(start_paused = true)]
async fn a_delayed_retry_over_a_bare_publisher_comes_back() {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(bare_later).out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.bare.later", 1, HeaderMap::new()).await;
    tb.advance(DELAY).await.expect("first copy");
    tb.advance(DELAY).await.expect("second copy");

    tb.broker::<MemoryBroker>()
        .subscriber("envelope.bare.later")
        .assert_called(3)
        .with(&Order { id: 1 });
    assert_eq!(log.lines_with(LEFT_BEHIND), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn the_headers_of_a_delivery_stay_behind_with_a_warning() {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(bare_later).out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.bare.later", 2, tenant()).await;
    tb.advance(DELAY).await.expect("the copy");

    tb.broker::<MemoryBroker>()
        .subscriber("envelope.bare.later")
        .assert_called(2)
        .with(&Order { id: 2 });
    let warned = log.lines_with(LEFT_BEHIND);
    assert_eq!(warned.len(), 1, "{warned:?}");
    for field in [
        "ruststream::dispatch",
        "subscription=envelope.bare.later",
        "destination=envelope.bare.later",
    ] {
        assert!(warned[0].contains(field), "{warned:?}");
    }
}

/// Spends a cap on a counting source and checks the dead letter: the payload and no header.
/// Returns what was warned about headers.
async fn dead_letter_from_a_counted_source(headers: HeaderMap) -> Vec<String> {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(counted)
                .max_attempts(nonzero!(3u32))
                .dead_letter("envelope.counted.dead")
                .out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.counted", 3, headers).await;

    tb.broker::<MemoryBroker>()
        .subscriber("envelope.counted")
        .assert_called(3);
    let dead = tb
        .broker::<MemoryBroker>()
        .published::<Order>("envelope.counted.dead")
        .assert_called_once()
        .with(&Order { id: 3 });
    assert!(
        dead.messages()[0].headers().is_empty(),
        "a bare destination keeps no headers"
    );
    log.lines_with(LEFT_BEHIND)
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_into_a_bare_destination_warns_about_the_delivery_headers() {
    let warned = dead_letter_from_a_counted_source(tenant()).await;

    assert_eq!(warned.len(), 1, "{warned:?}");
    assert!(
        warned[0].contains("destination=envelope.counted.dead"),
        "{warned:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn the_retry_count_alone_stays_behind_silently() {
    let warned = dead_letter_from_a_counted_source(HeaderMap::new()).await;

    assert_eq!(warned, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_publisher_that_picks_the_envelope_by_name_sends_a_bare_name_the_payload_alone() {
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(by_name_bare).out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "bare.envelope.by-name", 4, tenant()).await;
    tb.advance(DELAY).await.expect("the copy");

    tb.broker::<MemoryBroker>()
        .subscriber("bare.envelope.by-name")
        .assert_called(2)
        .with(&Order { id: 4 });
}

#[tokio::test(start_paused = true)]
async fn a_name_a_transform_chooses_per_delivery_is_asked_for_its_envelope() {
    let app =
        RustStream::new(AppInfo::new("envelope", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(named_per_delivery)
                .out_retry(ByNamePublish)
                .transform(ToBare)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.many", 5, tenant()).await;
    tb.advance(DELAY).await.expect("the copy");

    let copies = tb
        .broker::<MemoryBroker>()
        .published::<Order>("bare.envelope.named")
        .assert_called_once()
        .with(&Order { id: 5 });
    assert!(
        copies.messages()[0].headers().is_empty(),
        "a bare destination keeps no headers"
    );
}

/// Nothing declared: `retry()` is the broker's requeue, so the headers come back and the
/// publisher sends nothing.
#[tokio::test(start_paused = true)]
async fn a_retry_with_nothing_declared_is_the_brokers_own_requeue() {
    let seen = Seen {
        before: Arc::default(),
    };
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(seen))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(requeued).out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.requeued", 6, tenant()).await;

    tb.broker::<MemoryBroker>()
        .subscriber("envelope.requeued")
        .assert_called(2);
    tb.broker::<MemoryBroker>()
        .published::<Order>("envelope.requeued")
        .assert_called_once();
}

#[tokio::test(start_paused = true)]
async fn a_publisher_with_headers_sends_the_copy_as_it_did() {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(headered).out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.headered", 7, tenant()).await;
    tb.advance(DELAY).await.expect("the copy");

    let published = tb
        .broker::<MemoryBroker>()
        .published::<Order>("envelope.headered")
        .assert_called(2);
    let headers = published.messages()[1].headers();
    assert_eq!(headers.get_str("origin"), Some("by-name"));
    assert_eq!(headers.get_str("tenant"), Some("acme"));
    assert_eq!(headers.get_str(RETRY_COUNT_HEADER), Some("1"));
    assert_eq!(log.lines_with(LEFT_BEHIND), Vec::<String>::new());
}
