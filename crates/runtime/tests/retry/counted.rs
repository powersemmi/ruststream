//! A descriptor whose `Copies` is `Counted<..>` mounts like its path: the runtime publishes its
//! retry copies and its dead letter.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::bare_queue::BarePublish;
use crate::common;
use crate::copied_queue::ShapedSubscriber;
use crate::one_at_a_time::OneAtATime;

use std::future::ready;
use std::time::Duration;

use common::Order;
use ruststream::memory::{MemoryBroker, MemoryPosition, MemoryPublish, Retaining, Retention};
use ruststream::runtime::{
    AppInfo, HandlerOutcome, RETRY_COUNT_HEADER, RustStream, SubscriberSettings,
};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, Bare, Buffered, Counted, CountsDeliveries, NamedCopies, RedeliveryAddress,
    RedeliveryAddressed, StartAt, Subscribe, Subscriber, SubscriptionSource, nonzero, subscriber,
};

const RETRY_DELAY: Duration = Duration::from_secs(5);

#[subscriber("bins.now")]
async fn not_yet(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

#[subscriber("bins.later")]
async fn not_yet_later(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// A queue whose broker counts its deliveries and leaves the delayed copy to this process.
#[derive(Debug, Clone)]
struct CountedQueue {
    name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for CountedQueue
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

impl<C: Subscribe> CountsDeliveries<C> for CountedQueue
where
    C::Subscriber: Subscriber,
{
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

impl<C: Subscribe> RedeliveryAddressed<C> for CountedQueue
where
    C::Subscriber: Subscriber,
{
    fn redelivery_address(
        &self,
        _connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

/// A counted subscription that reads many destinations, so the mount site names one.
#[derive(Debug, Clone)]
struct CountedPattern {
    name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for CountedPattern
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = Counted<NamedCopies>;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

impl<C: Subscribe> CountsDeliveries<C> for CountedPattern
where
    C::Subscriber: Subscriber,
{
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

#[subscriber(CountedQueue { name: "parcels" })]
async fn never_ready(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

#[subscriber(CountedPattern { name: "crates" })]
async fn never_ready_named(order: &Order, ctx: &mut Context) -> HandlerOutcome {
    let _ = order.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_none() {
        HandlerOutcome::retry_after(RETRY_DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

#[tokio::test(start_paused = true)]
async fn a_counted_descriptor_retries_and_dead_letters_as_an_addressed_one() {
    let app =
        RustStream::new(AppInfo::new("counted", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(never_ready)
                .max_attempts(nonzero!(3u32))
                .dead_letter("parcels.dead")
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 1 })
        .to("parcels")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");
    tb.advance(RETRY_DELAY).await.expect("settle");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("parcels")
        .assert_called(3);
    tb.broker::<MemoryBroker>()
        .published::<Order>("parcels.dead")
        .assert_called_once()
        .with(&Order { id: 1 });
}

#[tokio::test(start_paused = true)]
async fn a_counted_named_descriptor_sends_its_copy_where_the_mount_site_says() {
    let app =
        RustStream::new(AppInfo::new("counted", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(never_ready_named)
                .out_retry(MemoryPublish)
                .to("crates")
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 2 })
        .to("crates")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("crates")
        .assert_called(2);
}

/// A stream descriptor whose `fresh` mode keeps no count.
#[derive(Debug, Clone, Copy)]
enum ReadMode {
    Pending,
    Fresh,
}

#[derive(Debug, Clone)]
struct CountedStream {
    stream: &'static str,
    mode: ReadMode,
}

const FRESH: &str = "the `fresh` read mode hands an entry out once";

impl<C: Subscribe> SubscriptionSource<C> for CountedStream
where
    C::Subscriber: Subscriber,
{
    type Subscriber = C::Subscriber;
    type Copies = Counted<Bare<AddressedCopies>>;

    fn name(&self) -> &str {
        self.stream
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        connected.subscribe(self.stream).await
    }
}

impl<C: Subscribe> CountsDeliveries<C> for CountedStream
where
    C::Subscriber: Subscriber,
{
    fn uncounted(&self) -> Option<&'static str> {
        match self.mode {
            ReadMode::Pending => None,
            ReadMode::Fresh => Some(FRESH),
        }
    }
}

impl<C: Subscribe> RedeliveryAddressed<C> for CountedStream
where
    C::Subscriber: Subscriber,
{
    fn redelivery_address(
        &self,
        _connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        ready(Ok(RedeliveryAddress::new(self.stream)))
    }
}

#[subscriber(Buffered::<OneAtATime<CountedStream>>::new(OneAtATime(CountedStream {
    stream: "entries",
    mode: ReadMode::Fresh,
})))]
async fn batched(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

#[subscriber(StartAt::<CountedStream, MemoryPosition>::new(
    CountedStream {
        stream: "entries",
        mode: ReadMode::Fresh,
    },
    MemoryPosition::Sequence(0),
))]
async fn replayed(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(Buffered::<OneAtATime<CountedStream>>::new(OneAtATime(CountedStream {
    stream: "entries",
    mode: ReadMode::Pending,
})))]
async fn counting(orders: &[Order]) -> HandlerOutcome {
    let _ = orders.len();
    HandlerOutcome::ack()
}

/// The text of the error `app` refuses to start with.
async fn refusal(app: RustStream) -> String {
    let Err(error) = TestApp::start(app).await else {
        panic!("the app started");
    };
    error.to_string()
}

fn retaining() -> MemoryBroker<Retaining> {
    MemoryBroker::retaining(Retention::Messages(nonzero!(8)))
}

#[tokio::test]
async fn a_wrapping_descriptor_is_refused_in_the_uncounted_mode_of_the_wrapped_one() {
    let info = || AppInfo::new("counted", "0.1.0");
    let buffered = RustStream::new(info()).with_broker(retaining(), |b| {
        b.include(batched.batch(nonzero!(8)))
            .max_attempts(nonzero!(3u32))
    });
    let start_at = RustStream::new(info()).with_broker(retaining(), |b| {
        b.include(replayed).max_attempts(nonzero!(3u32))
    });

    for (wrapper, app) in [("Buffered", buffered), ("StartAt", start_at)] {
        let error = refusal(app).await;
        assert!(error.contains(FRESH), "{wrapper}: {error}");
    }

    let app = RustStream::new(info()).with_broker(retaining(), |b| {
        b.include(counting.batch(nonzero!(8)))
            .max_attempts(nonzero!(3u32))
    });
    TestApp::start(app).await.expect("startup failed");
}

// The publisher of the copies writes no headers, so only the broker's own count can reach the cap.
#[tokio::test(start_paused = true)]
async fn a_cap_on_the_memory_broker_holds_with_no_header_anywhere() {
    let app =
        RustStream::new(AppInfo::new("counted", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(not_yet)
                .max_attempts(nonzero!(3u32))
                .dead_letter("bins.now.dead")
                .out_retry(BarePublish)
                .include(not_yet_later)
                .max_attempts(nonzero!(3u32))
                .dead_letter("bins.later.dead")
                .out_retry(BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for name in ["bins.now", "bins.later"] {
        tb.message(&Order { id: 6 })
            .to(name)
            .publish()
            .await
            .expect("publish");
    }
    tb.advance(RETRY_DELAY).await.expect("the second delivery");
    tb.advance(RETRY_DELAY).await.expect("the third delivery");

    for (name, dead) in [
        ("bins.now", "bins.now.dead"),
        ("bins.later", "bins.later.dead"),
    ] {
        tb.broker::<MemoryBroker>()
            .subscriber(name)
            .assert_called(3);
        tb.broker::<MemoryBroker>()
            .published::<Order>(dead)
            .assert_called_once()
            .with(&Order { id: 6 });
    }
}
