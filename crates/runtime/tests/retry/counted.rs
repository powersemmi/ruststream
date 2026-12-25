//! A descriptor whose `Copies` is `Counted<..>` mounts like its path: the runtime publishes its
//! retry copies and its dead letter.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::common;
use crate::copied_queue::ShapedSubscriber;

use std::future::ready;
use std::time::Duration;

use common::Order;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryPosition, MemoryPublish, Retaining,
};
use ruststream::runtime::{AppInfo, HandlerOutcome, RETRY_COUNT_HEADER, RustStream};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, Buffered, Counted, NamedCopies, RedeliveryAddress, RedeliveryAddressed,
    StartAt, Subscribe, Subscriber, SubscriptionSource, nonzero, subscriber,
};

const RETRY_DELAY: Duration = Duration::from_secs(5);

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
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        self.stream
    }

    fn uncounted(&self) -> Option<&'static str> {
        match self.mode {
            ReadMode::Pending => None,
            ReadMode::Fresh => Some(FRESH),
        }
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        connected.subscribe(self.stream).await
    }
}

fn answer<S>(source: &S) -> Option<&'static str>
where
    S: SubscriptionSource<ConnectedMemoryBroker<Retaining>>,
{
    source.uncounted()
}

#[test]
fn a_wrapping_descriptor_answers_uncounted_as_the_wrapped_one_does() {
    for (mode, expected) in [(ReadMode::Pending, None), (ReadMode::Fresh, Some(FRESH))] {
        let source = CountedStream {
            stream: "entries",
            mode,
        };
        let start = StartAt::new(source.clone(), MemoryPosition::Sequence(0));
        assert_eq!(answer(&start), expected, "StartAt, {mode:?}");
        assert_eq!(
            answer(&Buffered::new(source)),
            expected,
            "Buffered, {mode:?}"
        );
    }
}
