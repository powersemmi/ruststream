//! A declaration that allows one attempt (`max_attempts(1)`, a lone `dead_letter(..)`, both) ends
//! a message at its first failure: no copy goes back to the subscription, so it needs no count.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::future::ready;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryMessage, MemoryPublish, MemorySubscriber};
use ruststream::runtime::{Identity, IntoSource};
use ruststream::testing::TestApp;
use ruststream::{
    AckError, AddressedCopies, AddressesCopies, Bare, Buffered, CopyPath, NamedCopies,
    RedeliveryAddress, RedeliveryAddressed, Settle, Subscribe, Subscriber, SubscriptionSource,
    register_testable_broker,
};

use crate::bare_queue::BarePublish;
use crate::common::Order;
use crate::retry::declaration_bare_name::{Bus, ConnectedBus, Declared};
use crate::retry::envelope::{ByNamePublish, ToBare};

const DELAY: Duration = Duration::from_secs(5);

/// A subscription whose deliveries carry no headers and no count.
#[derive(Debug)]
struct Frames<Path = AddressedCopies> {
    name: &'static str,
    /// Whether the broker holds a delayed delivery back itself.
    delays: bool,
    path: PhantomData<fn() -> Path>,
}

impl<Path> Frames<Path> {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            delays: false,
            path: PhantomData,
        }
    }

    const fn delaying(name: &'static str) -> Self {
        Self {
            name,
            delays: true,
            path: PhantomData,
        }
    }
}

impl<Path> Clone for Frames<Path> {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            delays: self.delays,
            path: PhantomData,
        }
    }
}

impl<Path> IntoSource for Frames<Path> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<Path: CopyPath + 'static> SubscriptionSource<ConnectedMemoryBroker> for Frames<Path> {
    type Subscriber = FrameSubscriber;
    type Copies = Path;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<FrameSubscriber, MemoryError> {
        Ok(FrameSubscriber {
            inner: Subscribe::subscribe(connected, self.name).await?,
            delays: self.delays,
        })
    }
}

impl<Path: AddressesCopies + 'static> RedeliveryAddressed<ConnectedMemoryBroker> for Frames<Path> {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

struct FrameSubscriber {
    inner: MemorySubscriber,
    delays: bool,
}

impl Subscriber for FrameSubscriber {
    type Message = FrameMessage;
    type Error = <MemorySubscriber as Subscriber>::Error;

    const READS_HEADERS: bool = false;

    fn stream(&mut self) -> impl Stream<Item = Result<FrameMessage, Self::Error>> + Send + '_ {
        let delays = self.delays;
        self.inner.stream().map(move |item| {
            item.map(|inner| FrameMessage {
                inner,
                headers: HeaderMap::new(),
                delays,
            })
        })
    }
}

struct FrameMessage {
    inner: MemoryMessage,
    headers: HeaderMap,
    delays: bool,
}

impl IncomingMessage for FrameMessage {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

impl Settle for FrameMessage {
    async fn ack(self) -> Result<(), AckError> {
        self.inner.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        self.inner.nack(requeue).await
    }

    fn supports_nack_after(&self) -> bool {
        self.delays && self.inner.supports_nack_after()
    }

    async fn nack_after(self, delay: Duration) -> Result<(), AckError> {
        if self.delays {
            self.inner.nack_after(delay).await
        } else {
            Err(AckError::Unsupported)
        }
    }
}

#[derive(Clone, Default, FromRef)]
struct Calls {
    seen: Arc<AtomicU32>,
}

/// Retries the first three deliveries, so a copy that leaves is seen as a second call and a
/// delivery that goes round stops.
fn three_times(seen: &AtomicU32, outcome: HandlerOutcome) -> HandlerOutcome {
    if seen.fetch_add(1, Ordering::SeqCst) < 3 {
        outcome
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(Frames::<AddressedCopies>::new("bare.one.retry"))]
async fn retries(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry())
}

#[subscriber(Frames::<AddressedCopies>::new("bare.one.later"))]
async fn retries_later(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry_after(DELAY))
}

#[subscriber(Frames::<AddressedCopies>::new("bare.one.panic"), on_failure(panic = retry))]
async fn panics(_order: &Order) -> HandlerOutcome {
    panic!("the handler fails")
}

#[subscriber(Frames::<AddressedCopies>::new("bare.one.decode"), on_failure(decode = retry))]
async fn decodes(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(Buffered::<Frames>::new(Frames::new("bare.batch.retry")))]
async fn batch_retries(orders: &[Order], State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    let _ = orders;
    three_times(&seen, HandlerOutcome::retry())
}

#[subscriber(Buffered::<Frames>::new(Frames::new("bare.batch.later")))]
async fn batch_retries_later(
    orders: &[Order],
    State(seen): State<Arc<AtomicU32>>,
) -> HandlerOutcome {
    let _ = orders;
    three_times(&seen, HandlerOutcome::retry_after(DELAY))
}

#[subscriber(Buffered::<Frames>::new(Frames::new("bare.batch.panic")), on_failure(panic = retry))]
async fn batch_panics(orders: &[Order]) -> HandlerOutcome {
    panic!("the handler fails on {} orders", orders.len())
}

#[subscriber(
    Buffered::<Frames>::new(Frames::new("bare.batch.decode")),
    on_failure(decode = retry)
)]
async fn batch_decodes(orders: &[Order]) -> HandlerOutcome {
    let _ = orders;
    HandlerOutcome::ack()
}

/// A broker that holds the delay back itself, on a subscription that counts nothing.
#[subscriber(Frames::<AddressedCopies>::delaying("bare.held.later"))]
async fn held_later(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry_after(DELAY))
}

#[subscriber(Frames::<AddressedCopies>::delaying("bare.held.now"))]
async fn held_now(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry())
}

const DEAD: &str = "bare.one.dead";

fn info() -> AppInfo {
    AppInfo::new("one-attempt", "0.1.0")
}

/// Publishes one order (a body that does not decode where `garbled`), lets every delay pass, and
/// checks the subscription was handed it `calls` times and the dead letter took `dead` copies.
/// Returns the headers of those copies, which a publisher that writes none leaves empty.
async fn ends_after(
    tb: &TestApp<impl Send + Sync + 'static>,
    name: &str,
    garbled: bool,
    calls: usize,
    dead: usize,
) -> Vec<HeaderMap> {
    let broker = tb.broker::<MemoryBroker>();
    if garbled {
        broker.publish(name, &7u32).await.expect("publish");
    } else {
        broker
            .publish(name, &Order { id: 1 })
            .await
            .expect("publish");
    }
    for _ in 0..4 {
        tb.advance(DELAY).await.expect("settle");
    }

    broker.subscriber(name).assert_called(calls);
    let letters = broker.published::<u32>(DEAD);
    assert_eq!(letters.messages().len(), dead, "dead letters of {name}");
    letters
        .messages()
        .iter()
        .map(|letter| letter.headers().clone())
        .collect()
}

fn payload_alone(letters: &[HeaderMap]) {
    assert!(letters.iter().all(HeaderMap::is_empty), "the payload alone");
}

/// Runs `handler` under each declaration that allows one attempt.
macro_rules! under_each_declaration {
    ($handler:expr, $name:literal, $garbled:literal, $publisher:expr, $letters:expr, $calls:literal) => {
        let app = RustStream::new(info())
            .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
            .with_broker(MemoryBroker::new(), |b| {
                b.include($handler)
                    .max_attempts(nonzero!(1u32))
                    .out_retry($publisher)
            });
        let tb = TestApp::start(app).await.expect("startup failed");
        ends_after(&tb, $name, $garbled, $calls, 0).await;

        let app = RustStream::new(info())
            .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
            .with_broker(MemoryBroker::new(), |b| {
                b.include($handler).dead_letter(DEAD).out_retry($publisher)
            });
        let tb = TestApp::start(app).await.expect("startup failed");
        $letters(&ends_after(&tb, $name, $garbled, $calls, 1).await);

        let app = RustStream::new(info())
            .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
            .with_broker(MemoryBroker::new(), |b| {
                b.include($handler)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter(DEAD)
                    .out_retry($publisher)
            });
        let tb = TestApp::start(app).await.expect("startup failed");
        $letters(&ends_after(&tb, $name, $garbled, $calls, 1).await);
    };
}

/// A publisher that writes headers leaves them on the dead letter.
fn any(_letters: &[HeaderMap]) {}

macro_rules! ends_at_the_first_failure {
    ($test:ident, $handler:expr, $name:literal, $garbled:literal, $calls:literal) => {
        #[tokio::test(start_paused = true)]
        async fn $test() {
            under_each_declaration!(
                $handler,
                $name,
                $garbled,
                ByNamePublish,
                payload_alone,
                $calls
            );
            under_each_declaration!($handler, $name, $garbled, MemoryPublish, any, $calls);
        }
    };
}

ends_at_the_first_failure!(a_retry_ends_it, retries, "bare.one.retry", false, 1);
ends_at_the_first_failure!(
    a_delayed_retry_ends_it,
    retries_later,
    "bare.one.later",
    false,
    1
);
ends_at_the_first_failure!(
    a_panic_retried_by_policy_ends_it,
    panics,
    "bare.one.panic",
    false,
    1
);
ends_at_the_first_failure!(
    a_decode_retried_by_policy_ends_it,
    decodes,
    "bare.one.decode",
    true,
    1
);
ends_at_the_first_failure!(
    a_batch_retry_ends_it,
    batch_retries.batch(nonzero!(1)),
    "bare.batch.retry",
    false,
    1
);
ends_at_the_first_failure!(
    a_delayed_batch_retry_ends_it,
    batch_retries_later.batch(nonzero!(1)),
    "bare.batch.later",
    false,
    1
);
ends_at_the_first_failure!(
    a_batch_panic_retried_by_policy_ends_it,
    batch_panics.batch(nonzero!(1)),
    "bare.batch.panic",
    false,
    1
);
// A batch of which no element decodes never reaches the handler.
ends_at_the_first_failure!(
    a_batch_decode_retried_by_policy_ends_it,
    batch_decodes.batch(nonzero!(1)),
    "bare.batch.decode",
    true,
    0
);

#[subscriber(Frames::<NamedCopies>::new("bare.named.retry"))]
async fn named_copies(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry())
}

#[subscriber(Frames::<Bare<AddressedCopies>>::new("bare.typed.retry"))]
async fn typed_bare_retries(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry())
}

// A lone dead letter declares one attempt in its type, so nothing in the types asks for a count:
// neither of a subscription that reads the payload alone nor of a publisher that writes it alone.
#[tokio::test(start_paused = true)]
async fn a_lone_dead_letter_mounts_where_the_types_rule_out_a_count() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(typed_bare_retries)
                .dead_letter(DEAD)
                .out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    payload_alone(&ends_after(&tb, "bare.typed.retry", false, 1, 1).await);

    let router = Router::new()
        .include(retries)
        .dead_letter(DEAD)
        .out_retry(BarePublish)
        .build();
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| b.include_router(router));
    let tb = TestApp::start(app).await.expect("startup failed");
    payload_alone(&ends_after(&tb, "bare.one.retry", false, 1, 1).await);
}

/// A cap of one is read before the delay a broker would hold.
#[tokio::test(start_paused = true)]
async fn a_cap_of_one_is_read_before_the_brokers_own_delay() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(held_later)
                .max_attempts(nonzero!(1u32))
                .dead_letter(DEAD)
                .out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    ends_after(&tb, "bare.held.later", false, 1, 1).await;
}

// Not intended behaviour, only the behaviour of 0.8: under a lone dead letter `retry_after` goes
// back through the broker's own delay, because only a cap reads the dead letter there. #985
// changes it (0.9).
#[tokio::test(start_paused = true)]
async fn a_lone_dead_letter_leaves_a_delayed_retry_to_the_brokers_own_delay() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(held_later)
                .dead_letter(DEAD)
                .out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    ends_after(&tb, "bare.held.later", false, 4, 0).await;
}

#[tokio::test(start_paused = true)]
async fn a_lone_dead_letter_takes_an_immediate_retry_even_where_the_broker_delays() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(held_now)
                .dead_letter(DEAD)
                .out_retry(ByNamePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    ends_after(&tb, "bare.held.now", false, 1, 1).await;
}

/// The answer of a [`Bus`] whose bare names open a subscription with no headers.
struct Frameless;

register_testable_broker!(Bus<Frameless>);

impl Subscribe for ConnectedBus<Frameless> {
    type Subscriber = FrameSubscriber;
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<FrameSubscriber, Self::Error> {
        Ok(FrameSubscriber {
            inner: Subscribe::subscribe(&self.inner, name).await?,
            delays: false,
        })
    }
}

#[subscriber("bare.name")]
async fn named(_order: &Order, State(seen): State<Arc<AtomicU32>>) -> HandlerOutcome {
    three_times(&seen, HandlerOutcome::retry())
}

/// What a refusal says where the subscription reads the payload alone and gives no reason.
const PAYLOAD_ALONE: &str = "The broker's count: this subscription does not declare that the \
                             broker counts its deliveries. The retry header: this subscription \
                             reads the payload alone, so a count on a copy never comes back to \
                             it. Subscribe in a mode in which the broker counts the deliveries \
                             itself, if the subscription has one, or read it in a format with \
                             headers, if the broker offers one; no publisher named with \
                             `.out_retry(..)` helps here. ";

/// The whole text of the refusal of a cap on a subscription that reads the payload alone.
fn refused(subscription: &str, cap: u32) -> String {
    format!(
        "subscription failed: subscription `{subscription}`: `max_attempts({cap})` cannot be \
         applied: nothing counts the attempts. {PAYLOAD_ALONE}Or declare `max_attempts(1)`, which \
         ends a message at its first failure and needs no count, or remove `.max_attempts(..)`"
    )
}

/// The text of the error `app` refuses to start with.
async fn refusal(app: RustStream<Identity, Calls>) -> String {
    let Err(error) = TestApp::start(app).await else {
        panic!("the app started");
    };
    error.to_string()
}

#[tokio::test]
async fn a_second_attempt_needs_a_count_the_subscription_reads() {
    for cap in [2, 3] {
        let app = RustStream::new(info())
            .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
            .with_broker(MemoryBroker::new(), |b| {
                b.include(retries)
                    .max_attempts(NonZeroU32::new(cap).expect("a cap is not zero"))
                    .dead_letter(DEAD)
                    .out_retry(MemoryPublish)
            });
        assert_eq!(refusal(app).await, refused("bare.one.retry", cap));
    }
}

// A destination chosen per delivery is only warned about where the subscription reads headers.
#[tokio::test]
async fn a_transform_that_names_the_copies_does_not_help_a_subscription_that_reads_no_headers() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(named_copies)
                .max_attempts(nonzero!(3u32))
                .out_retry(ByNamePublish)
                .transform(ToBare)
        });
    assert_eq!(refusal(app).await, refused("bare.named.retry", 3));
}

// A buffered subscription is the one wrapper startup asks: it reads what its inner one reads.
#[tokio::test]
async fn a_buffered_subscription_needs_a_count_its_inner_one_reads() {
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(batch_retries.batch(nonzero!(1)))
                .max_attempts(nonzero!(3u32))
        });
    assert_eq!(refusal(app).await, refused("bare.batch.retry", 3));
}

#[tokio::test]
async fn a_bare_name_is_judged_by_what_its_subscription_reads() {
    let declared = Declared::default();
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(Bus::<Frameless>::new(&declared), |b| {
            b.include(named).max_attempts(nonzero!(3u32))
        });
    assert_eq!(refusal(app).await, refused("bare.name", 3));

    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(Calls::default()))
        .with_broker(Bus::<Frameless>::new(&declared), |b| {
            b.include(named).max_attempts(nonzero!(1u32))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    let broker = tb.broker::<Bus<Frameless>>();
    broker
        .publish("bare.name", &Order { id: 1 })
        .await
        .expect("publish");
    tb.settle().await.expect("settle");
    broker.subscriber("bare.name").assert_called_once();
}
