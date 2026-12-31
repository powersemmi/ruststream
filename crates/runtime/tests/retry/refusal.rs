//! A cap or a dead letter that nothing counts stops the app at startup, where only a value could
//! tell: the publisher's envelope by name, or the mode of a counted descriptor. Where the app
//! starts, the cap holds, and it reads one count.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::future::ready;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::memory::prelude::*;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryMessage, MemoryPublish, MemoryPublisher, MemorySubscriber,
};
use ruststream::runtime::IntoSource;
use ruststream::testing::TestApp;
use ruststream::{
    AckError, AddressedCopies, AddressesCopies, Bare, CopyPath, Counted, CountedPath,
    CountsDeliveries, FromFramework, NamedCopies, OutgoingMessage, PairError, PublishOutcome,
    RedeliveryAddress, RedeliveryAddressed, Settle, Subscribe, Subscriber, SubscriptionSource,
    Take,
};

use crate::bare_queue::BarePublish;
use crate::common::Order;
use crate::retry::envelope::{ByNamePublish, ManyQueues, ToBare};

const DELAY: Duration = Duration::from_secs(5);

/// Why the fresh mode of [`Moded`] keeps no count, and the way out.
const FRESH: &str = "The `fresh` mode hands an entry out once. Subscribe in the counting mode, or \
                     publish the copies through a publisher that writes headers";

/// Why the restarting mode of [`Moded`] keeps no count, and the way out.
const RESTARTS: &str = "The `restarting` mode starts the count over with each copy. Subscribe in \
                        the counting mode";

/// What the list mode of [`Moded`] says, as the Redis crate does of a list read through `NoOp`.
const LIST: &str = "Redis keeps no count of how often a list element was delivered, and this \
                    subscription reads the payload alone (an envelope without headers, such as \
                    `NoOp`). Give it an envelope with headers, which its producers write too";

/// The way out every refusal ends with.
const REMOVE: &str = "Or remove `.max_attempts(..)` and `.dead_letter(..)`: a dead letter needs \
                      the count as a cap does";

/// What a refusal says where the source gives no reason, before the header's side.
const UNEXPLAINED: &str = "The broker's count: this subscription does not declare that the broker \
                           counts its deliveries. The retry header: ";

/// The general advice where the publisher of the copies writes no headers.
const PUBLISHER_WAYS: &str = "Name a publisher that writes headers with `.out_retry(policy)` \
                              after the declaration, or remove the `.out_retry(..)` that names \
                              one without them. Or subscribe in a mode in which the broker \
                              counts the deliveries itself, if the subscription has one. Or, \
                              where the subscription reads the payload alone, read it in a format \
                              with headers, if the broker offers one; no publisher named with \
                              `.out_retry(..)` helps there. ";

/// The whole text of a refusal of `declared` on `subscription`, which says `why`.
fn refused(subscription: &str, declared: &str, why: &str) -> String {
    format!(
        "subscription failed: subscription `{subscription}`: {declared} cannot be applied: \
         nothing counts the attempts. {why}{REMOVE}"
    )
}

/// Whether the broker counts the deliveries of a [`Moded`] subscription.
#[derive(Debug, Clone, Copy)]
enum Mode {
    /// The in-memory broker counts its own requeues and delayed redeliveries.
    Counting,
    /// Deliveries report no count and the broker holds none back for a delay.
    Fresh,
    /// Every delivery reports itself as the first one, as where the broker's count belongs to the
    /// copy it reads; the broker holds none back for a delay.
    Restarting,
    /// A list element: no count, and no delay held by the broker.
    List,
}

/// A counted descriptor with a mode that keeps no count, on the copy path `Path`.
#[derive(Debug)]
struct Moded<Path> {
    name: &'static str,
    mode: Mode,
    path: PhantomData<fn() -> Path>,
}

impl<Path> Moded<Path> {
    const fn new(name: &'static str, mode: Mode) -> Self {
        Self {
            name,
            mode,
            path: PhantomData,
        }
    }
}

impl<Path> Clone for Moded<Path> {
    fn clone(&self) -> Self {
        Self::new(self.name, self.mode)
    }
}

impl<Path> IntoSource for Moded<Path> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<Path: CopyPath + 'static> SubscriptionSource<ConnectedMemoryBroker> for Moded<Path> {
    type Subscriber = ModedSubscriber;
    type Copies = Path;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<ModedSubscriber, MemoryError> {
        Ok(ModedSubscriber {
            inner: Subscribe::subscribe(connected, self.name).await?,
            mode: self.mode,
        })
    }
}

impl<Path: CountedPath + 'static> CountsDeliveries<ConnectedMemoryBroker> for Moded<Path> {
    fn uncounted(&self) -> Option<&'static str> {
        match self.mode {
            Mode::Counting => None,
            Mode::Fresh => Some(FRESH),
            Mode::Restarting => Some(RESTARTS),
            Mode::List => Some(LIST),
        }
    }
}

impl<Path: AddressesCopies + 'static> RedeliveryAddressed<ConnectedMemoryBroker> for Moded<Path> {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

struct ModedSubscriber {
    inner: MemorySubscriber,
    mode: Mode,
}

impl Subscriber for ModedSubscriber {
    type Message = ModedMessage;
    type Error = <MemorySubscriber as Subscriber>::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<ModedMessage, Self::Error>> + Send + '_ {
        let mode = self.mode;
        self.inner
            .stream()
            .map(move |item| item.map(|inner| ModedMessage { inner, mode }))
    }
}

struct ModedMessage {
    inner: MemoryMessage,
    mode: Mode,
}

impl IncomingMessage for ModedMessage {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }

    fn redelivery_count(&self) -> Option<u64> {
        match self.mode {
            Mode::Counting => self.inner.redelivery_count(),
            Mode::Fresh | Mode::List => None,
            Mode::Restarting => Some(1),
        }
    }
}

impl Settle for ModedMessage {
    async fn ack(self) -> Result<(), AckError> {
        self.inner.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        self.inner.nack(requeue).await
    }

    fn supports_nack_after(&self) -> bool {
        matches!(self.mode, Mode::Counting) && self.inner.supports_nack_after()
    }

    async fn nack_after(self, delay: Duration) -> Result<(), AckError> {
        match self.mode {
            Mode::Counting => self.inner.nack_after(delay).await,
            Mode::Fresh | Mode::Restarting | Mode::List => Err(AckError::Unsupported),
        }
    }
}

type Addressed = Moded<Counted<AddressedCopies>>;
type AloneAddressed = Moded<Counted<Bare<AddressedCopies>>>;
type ManyNamed = Moded<Counted<NamedCopies>>;

#[subscriber(Addressed::new("refusal.counting", Mode::Counting))]
async fn counting(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(Addressed::new("refusal.fresh", Mode::Fresh))]
async fn fresh(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(AloneAddressed::new("refusal.alone", Mode::Fresh))]
async fn fresh_alone(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(ManyNamed::new("refusal.many", Mode::Fresh))]
async fn fresh_many(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(AloneAddressed::new("jobs", Mode::List))]
async fn list_alone(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// A queue whose name the publisher below reads as one with no headers.
#[subscriber(Moded::<AddressedCopies>::new("bare.refusal", Mode::Fresh))]
async fn bare_name(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(Moded::<AddressedCopies>::new("refusal.headed", Mode::Fresh))]
async fn headed_name(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(ManyQueues::new("refusal.queues"))]
async fn many_queues(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// The calls a handler that retries at once has seen.
#[derive(Clone, Default, FromRef)]
struct Calls {
    retried: Arc<AtomicU32>,
}

/// Asks for the delivery again at once. The bound stops a cap that never fires: an immediate
/// retry leaves the paused clock nothing to hold it back with.
fn retry_at_once(calls: &AtomicU32) -> HandlerOutcome {
    if calls.fetch_add(1, Ordering::SeqCst) < 8 {
        HandlerOutcome::retry()
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(Addressed::new("refusal.counting.now", Mode::Counting))]
async fn counting_now(_order: &Order, State(retried): State<Arc<AtomicU32>>) -> HandlerOutcome {
    retry_at_once(&retried)
}

#[subscriber(Addressed::new("refusal.restarting", Mode::Restarting))]
async fn restarting(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry_after(DELAY)
}

#[subscriber(Addressed::new("refusal.restarting.now", Mode::Restarting))]
async fn restarting_now(_order: &Order, State(retried): State<Arc<AtomicU32>>) -> HandlerOutcome {
    retry_at_once(&retried)
}

fn info() -> AppInfo {
    AppInfo::new("refusal", "0.1.0")
}

/// The text of the error `app` refuses to start with.
async fn refusal(app: RustStream) -> String {
    let Err(error) = TestApp::start(app).await else {
        panic!("the app started");
    };
    error.to_string()
}

async fn starts(app: RustStream) {
    TestApp::start(app).await.expect("startup failed");
}

#[tokio::test]
async fn a_cap_is_refused_where_the_publisher_keeps_no_headers_at_the_destination() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(bare_name)
                .max_attempts(nonzero!(3u32))
                .dead_letter("refusal.dead")
                .out_retry(ByNamePublish)
        }),
    )
    .await;

    assert_eq!(
        error,
        refused(
            "bare.refusal",
            "`max_attempts(3)` and `dead_letter(..)`",
            &format!(
                "{UNEXPLAINED}a retry copy to `bare.refusal` is sent without headers. \
                 {PUBLISHER_WAYS}"
            ),
        )
    );
}

#[tokio::test]
async fn a_lone_dead_letter_is_refused_as_a_cap_is() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(bare_name)
                .dead_letter("refusal.dead")
                .out_retry(ByNamePublish)
        }),
    )
    .await;

    assert_eq!(
        error,
        refused(
            "bare.refusal",
            "`dead_letter(..)`",
            &format!(
                "{UNEXPLAINED}a retry copy to `bare.refusal` is sent without headers. \
                 {PUBLISHER_WAYS}"
            ),
        )
    );
}

#[tokio::test]
async fn a_cap_of_one_attempt_is_refused_as_any_other() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(bare_name)
                .max_attempts(nonzero!(1u32))
                .out_retry(ByNamePublish)
        }),
    )
    .await;

    assert!(
        error.contains("`max_attempts(1)` cannot be applied"),
        "{error}"
    );
}

#[tokio::test]
async fn a_counted_descriptor_in_a_mode_that_keeps_no_count_is_refused_with_its_reason() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(fresh)
                .max_attempts(nonzero!(3u32))
                .out_retry(BarePublish)
        }),
    )
    .await;

    assert_eq!(
        error,
        refused("refusal.fresh", "`max_attempts(3)`", &format!("{FRESH}. "))
    );
}

#[tokio::test]
async fn a_subscription_that_reads_the_payload_alone_is_refused_whatever_publishes_its_copies() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(fresh_alone)
                .max_attempts(nonzero!(3u32))
                .out_retry(MemoryPublish)
        }),
    )
    .await;

    assert_eq!(
        error,
        refused("refusal.alone", "`max_attempts(3)`", &format!("{FRESH}. "))
    );
}

#[tokio::test]
async fn a_reason_is_printed_with_no_general_advice_after_it() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(list_alone).max_attempts(nonzero!(3u32))
        }),
    )
    .await;

    assert_eq!(
        error,
        "subscription failed: subscription `jobs`: `max_attempts(3)` cannot be applied: \
         nothing counts the attempts. Redis keeps no count of how often a list element was \
         delivered, and this subscription reads the payload alone (an envelope without headers, \
         such as `NoOp`). Give it an envelope with headers, which its producers write too. Or \
         remove `.max_attempts(..)` and `.dead_letter(..)`: a dead letter needs the count as a \
         cap does"
    );
}

#[tokio::test]
async fn the_destination_the_mount_site_names_is_the_one_asked_about() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(many_queues)
                .max_attempts(nonzero!(3u32))
                .out_retry(ByNamePublish)
                .to("bare.elsewhere")
        }),
    )
    .await;

    assert!(
        error.contains("a retry copy to `bare.elsewhere` is sent without headers"),
        "{error}"
    );
}

#[tokio::test]
async fn a_destination_a_transform_names_is_judged_by_the_payload_form() {
    // By name the publisher keeps headers at some destinations, so the app starts.
    starts(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(many_queues)
                .max_attempts(nonzero!(3u32))
                .out_retry(ByNamePublish)
                .transform(ToBare)
        }),
    )
    .await;

    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(fresh_many)
                .max_attempts(nonzero!(3u32))
                .out_retry(BarePublish)
                .transform(ToBare)
        }),
    )
    .await;
    assert_eq!(
        error,
        refused("refusal.many", "`max_attempts(3)`", &format!("{FRESH}. "))
    );
}

#[tokio::test]
async fn the_dead_letter_destination_plays_no_part() {
    starts(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(headed_name)
                .max_attempts(nonzero!(3u32))
                .dead_letter("bare.refusal.dead")
                .out_retry(ByNamePublish)
        }),
    )
    .await;
}

#[tokio::test]
async fn a_registration_that_declares_nothing_starts_without_a_count() {
    starts(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(fresh).out_retry(BarePublish)
        }),
    )
    .await;
}

/// Three deliveries of one order, then the dead letter.
async fn holds_the_cap(tb: &TestApp<impl Send + Sync + 'static>, name: &str, dead: &str) {
    tb.message(&Order { id: 1 })
        .to(name)
        .publish()
        .await
        .expect("publish");
    for _ in 0..3 {
        tb.advance(DELAY).await.expect("settle");
    }

    tb.broker::<MemoryBroker>()
        .subscriber(name)
        .assert_called(3);
    tb.broker::<MemoryBroker>()
        .published::<Order>(dead)
        .assert_called_once()
        .with(&Order { id: 1 });
}

#[tokio::test(start_paused = true)]
async fn a_counted_descriptor_holds_its_cap_with_no_header_anywhere() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(counting)
            .max_attempts(nonzero!(3u32))
            .dead_letter("refusal.counting.dead")
            .out_retry(BarePublish)
    });

    let tb = TestApp::start(app).await.expect("startup failed");

    holds_the_cap(&tb, "refusal.counting", "refusal.counting.dead").await;
}

#[tokio::test(start_paused = true)]
async fn a_publisher_with_headers_counts_for_a_mode_that_does_not() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(fresh)
            .max_attempts(nonzero!(3u32))
            .dead_letter("refusal.fresh.dead")
    });

    let tb = TestApp::start(app).await.expect("startup failed");

    holds_the_cap(&tb, "refusal.fresh", "refusal.fresh.dead").await;
}

/// Whether the descriptor below has subscribed, which is how its publisher learns the envelope.
static LEARNED_BARE: AtomicBool = AtomicBool::new(false);

/// A queue whose subscription tells the publisher that the name keeps no headers.
#[derive(Debug, Clone)]
struct Learning {
    name: &'static str,
}

impl IntoSource for Learning {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Learning {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        LEARNED_BARE.store(true, Ordering::SeqCst);
        Subscribe::subscribe(connected, "refusal.learning").await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Learning {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new("refusal.learning")))
    }
}

#[derive(Clone)]
struct Learned(MemoryPublisher);

impl Publisher for Learned {
    type Payload = Take;
    type Error = <MemoryPublisher as Publisher>::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Take> {
        self.0.send(msg, options, by).await
    }

    fn carries_headers(&self, _destination: &str) -> bool {
        !LEARNED_BARE.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy)]
struct LearnedPublish;

impl PublishPolicy<ConnectedMemoryBroker> for LearnedPublish {
    type Live = Learned;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<Learned, PairError> {
        Ok(Learned(Publish.pair(connected).await?))
    }
}

#[subscriber(Learning { name: "refusal.learning" })]
async fn learning(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[tokio::test]
async fn the_publisher_is_asked_after_the_subscription_opens() {
    let error = refusal(
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(learning)
                .max_attempts(nonzero!(3u32))
                .out_retry(LearnedPublish)
        }),
    )
    .await;

    assert!(
        error.contains("a retry copy to `refusal.learning` is sent without headers"),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_delayed_retry_is_counted_by_the_header_where_the_broker_count_starts_over() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(restarting)
            .max_attempts(nonzero!(3u32))
            .dead_letter("refusal.restarting.dead")
    });
    let tb = TestApp::start(app).await.expect("startup failed");

    holds_the_cap(&tb, "refusal.restarting", "refusal.restarting.dead").await;
}

#[tokio::test(start_paused = true)]
async fn an_immediate_retry_is_a_copy_where_the_broker_count_starts_over() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(restarting_now)
                .max_attempts(nonzero!(3u32))
                .dead_letter("refusal.restarting.now.dead")
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    holds_the_cap(&tb, "refusal.restarting.now", "refusal.restarting.now.dead").await;

    // The message and the two copies that carry the count forward.
    tb.broker::<MemoryBroker>()
        .published::<Order>("refusal.restarting.now")
        .assert_called(3);
}

#[tokio::test(start_paused = true)]
async fn an_immediate_retry_stays_the_brokers_requeue_where_the_broker_counts() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(counting_now)
                .max_attempts(nonzero!(3u32))
                .dead_letter("refusal.counting.now.dead")
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    holds_the_cap(&tb, "refusal.counting.now", "refusal.counting.now.dead").await;

    tb.broker::<MemoryBroker>()
        .published::<Order>("refusal.counting.now")
        .assert_called_once();
}
