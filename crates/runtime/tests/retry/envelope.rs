//! Retries over an envelope with no headers: the copy is the payload alone.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::io;
use std::iter::once;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ruststream::diagnostics::TracingLogger;
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher, MemorySubscriber};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishContext, PublishLayer,
    PublishNext, PublishPipeline, RETRY_COUNT_HEADER,
};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, Counted, CountsDeliveries, FromFramework, NamedCopies, OutgoingMessage,
    PairError, PublishMessageError, PublishOutcome, RedeliveryAddress, RedeliveryAddressed,
    Subscribe, SubscriptionSource, Take,
};

use crate::bare_queue::{BarePublish, NO_ROOM};
use crate::common::Order;
use crate::copied_queue::{Queue, ShapedSubscriber};
use crate::log_capture::Captured;

const DELAY: Duration = Duration::from_secs(5);

/// What the runtime warns when a copy is sent without the delivery's headers.
const LEFT_BEHIND: &str = "the copy is sent without the delivery's headers";
/// What the warning about a copy a declared cap cannot count says.
const UNCOUNTABLE: &str = "the retry count is lost";

/// A publisher that picks the envelope by name: a `bare.` name keeps no headers. Where it has a
/// [`Base`], every message it sends starts from a constant of its own.
#[derive(Clone)]
pub(crate) struct ByName(MemoryPublisher, Base);

/// Whether a [`ByName`] starts its messages from a constant.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Base {
    Named,
    Absent,
}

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
        (self.1 == Base::Named).then(|| BASE.get_or_init(|| once(("origin", "by-name")).collect()))
    }

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ByNamePublish;

impl PublishPolicy<ConnectedMemoryBroker> for ByNamePublish {
    type Live = ByName;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<ByName, PairError> {
        Ok(ByName(Publish.pair(connected).await?, Base::Named))
    }
}

/// [`ByName`] with no constant.
#[derive(Clone, Copy, Default)]
pub(crate) struct UnbasedByNamePublish;

impl PublishPolicy<ConnectedMemoryBroker> for UnbasedByNamePublish {
    type Live = ByName;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<ByName, PairError> {
        Ok(ByName(Publish.pair(connected).await?, Base::Absent))
    }
}

/// A queue whose broker counts its deliveries: the in-memory broker counts its own requeues and
/// delayed redeliveries.
#[derive(Clone)]
pub(crate) struct CountedQueue(&'static str);

impl CountedQueue {
    pub(crate) const fn new(name: &'static str) -> Self {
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

impl CountsDeliveries<ConnectedMemoryBroker> for CountedQueue {
    fn uncounted(&self) -> Option<&'static str> {
        None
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
pub(crate) struct ManyQueues {
    name: &'static str,
}

impl ManyQueues {
    pub(crate) const fn new(name: &'static str) -> Self {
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

/// Many destinations on a counted descriptor; `uncounted` is its answer about its own count.
#[derive(Clone)]
struct CountedMany {
    queues: ManyQueues,
    uncounted: Option<&'static str>,
}

impl SubscriptionSource<ConnectedMemoryBroker> for CountedMany {
    type Subscriber = ShapedSubscriber<MemorySubscriber>;
    type Copies = Counted<NamedCopies>;

    fn name(&self) -> &str {
        self.queues.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<Self::Subscriber, MemoryError> {
        SubscriptionSource::subscribe(self.queues, connected).await
    }
}

impl CountsDeliveries<ConnectedMemoryBroker> for CountedMany {
    fn uncounted(&self) -> Option<&'static str> {
        self.uncounted
    }
}

/// Names every copy from the delivery, to a queue with no room for headers.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ToBare;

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

#[subscriber(CountedMany {
    queues: ManyQueues::new("envelope.many.counted"),
    uncounted: None,
})]
async fn counted_per_delivery(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(CountedMany {
    queues: ManyQueues::new("envelope.many.uncounted"),
    uncounted: Some("this mode hands a delivery out once"),
})]
async fn uncounted_per_delivery(_order: &Order) -> HandlerOutcome {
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
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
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
    assert_eq!(log.lines_with(UNCOUNTABLE), Vec::<String>::new());
}

/// Writes a header on everything it wraps.
#[derive(Clone)]
struct Stamped;

impl PublishLayer for Stamped {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("stamped", "yes");
        next.run(out).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_header_layer_does_not_lose_a_copy_named_per_delivery() {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .publish_layer(Stamped)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(named_per_delivery)
                .out_retry(ByNamePublish)
                .transform(ToBare)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.many", 6, HeaderMap::new()).await;
    tb.advance(DELAY).await.expect("the copy");

    let copies = tb
        .broker::<MemoryBroker>()
        .published::<Order>("bare.envelope.named")
        .assert_called_once()
        .with(&Order { id: 6 });
    assert!(
        copies.messages()[0].headers().is_empty(),
        "a bare destination keeps no headers"
    );
    let warned = log.lines_with("is left out of the publish");
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert!(
        warned[0].contains("destination=bare.envelope.named"),
        "{warned:?}"
    );
}

/// Two orders sent to `from`, and the copy of each.
async fn copy_two(tb: &TestApp<impl Send + Sync + 'static>, from: &str, headers: HeaderMap) {
    send(tb, from, 1, headers.clone()).await;
    send(tb, from, 2, headers).await;
    tb.advance(DELAY).await.expect("the copies");
    tb.broker::<MemoryBroker>()
        .published::<Order>("bare.envelope.named")
        .assert_called(2);
}

/// One warning for each copy, naming the subscription and where the copy went.
fn assert_uncountable(log: &Captured, subscription: &str) {
    let warned = log.lines_with(UNCOUNTABLE);
    assert_eq!(warned.len(), 2, "{warned:?}");
    for field in [
        "ruststream::dispatch".to_owned(),
        format!("subscription={subscription} "),
        "destination=bare.envelope.named".to_owned(),
    ] {
        assert!(warned[0].contains(&field), "{warned:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn each_copy_a_cap_cannot_count_is_warned_about() {
    for headers in [tenant(), HeaderMap::new()] {
        let log = Captured::default();
        let _guard = log.install();
        let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
            .logger(TracingLogger)
            .with_broker(MemoryBroker::new(), |b| {
                b.include(named_per_delivery)
                    .max_attempts(nonzero!(3u32))
                    .out_retry(ByNamePublish)
                    .transform(ToBare)
            });
        let tb = TestApp::start(app).await.expect("startup failed");

        copy_two(&tb, "envelope.many", headers).await;

        assert_uncountable(&log, "envelope.many");
    }
}

#[tokio::test(start_paused = true)]
async fn a_counted_descriptor_is_warned_about_only_in_the_mode_that_keeps_no_count() {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(counted_per_delivery)
                .max_attempts(nonzero!(3u32))
                .out_retry(ByNamePublish)
                .transform(ToBare)
                .include(uncounted_per_delivery)
                .max_attempts(nonzero!(3u32))
                .out_retry(ByNamePublish)
                .transform(ToBare)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "envelope.many.counted", 1, HeaderMap::new()).await;
    tb.advance(DELAY).await.expect("the copy");
    assert_eq!(log.lines_with(UNCOUNTABLE), Vec::<String>::new());

    send(&tb, "envelope.many.uncounted", 2, HeaderMap::new()).await;
    tb.advance(DELAY).await.expect("the copy");
    let warned = log.lines_with(UNCOUNTABLE);
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert!(
        warned[0].contains("subscription=envelope.many.uncounted "),
        "{warned:?}"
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

/// The constant of the retry publisher is not a header of the delivery, so nothing is warned about.
#[tokio::test(start_paused = true)]
async fn the_constant_of_the_retry_publisher_stays_off_a_bare_name_silently() {
    let log = Captured::default();
    let _guard = log.install();
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(by_name_bare).out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "bare.envelope.by-name", 8, HeaderMap::new()).await;
    tb.advance(DELAY).await.expect("the copy");

    let published = tb
        .broker::<MemoryBroker>()
        .published::<Order>("bare.envelope.by-name")
        .assert_called(2);
    assert!(published.messages()[1].headers().is_empty());
    assert_eq!(log.lines_with(LEFT_BEHIND), Vec::<String>::new());
}

/// Moves what goes to a `bare.` name to one with headers.
#[derive(Clone)]
struct ToHeadered;

impl BarePublishLayer for ToHeadered {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name().starts_with("bare.") {
            out.set_name("envelope.moved");
        }
        next.run(out).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_layer_moving_a_copy_from_a_bare_name_lays_the_constant() {
    let app = RustStream::new(AppInfo::new("envelope", "0.1.0"))
        .publish_layer(ToHeadered)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(by_name_bare).out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    send(&tb, "bare.envelope.by-name", 9, HeaderMap::new()).await;
    tb.advance(DELAY).await.expect("the copy");

    let moved = tb
        .broker::<MemoryBroker>()
        .published::<Order>("envelope.moved")
        .assert_called_once();
    assert_eq!(
        moved.messages()[0].headers().get_str("origin"),
        Some("by-name")
    );
}
