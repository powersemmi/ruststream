//! A descriptor whose `Copies` is `Bare<..>` mounts like the path inside: the runtime publishes its
//! retry copies to the address the descriptor reports, or to the one the mount site names.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::common;
use crate::copied_queue::ShapedSubscriber;

use std::future::ready;
use std::time::Duration;

use common::Order;
use ruststream::memory::{MemoryBroker, MemoryPublish};
use ruststream::runtime::{AppInfo, HandlerOutcome, RETRY_COUNT_HEADER, RustStream};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, Bare, NamedCopies, RedeliveryAddress, RedeliveryAddressed, Subscribe,
    Subscriber, SubscriptionSource, subscriber,
};

const RETRY_DELAY: Duration = Duration::from_secs(5);

/// A queue whose own entries keep no headers, so this process publishes the copies.
#[derive(Debug, Clone)]
struct BareList {
    name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for BareList
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = Bare<AddressedCopies>;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

impl<C: Subscribe> RedeliveryAddressed<C> for BareList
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

/// The same entries read from many lists at once, so the descriptor names no address.
#[derive(Debug, Clone)]
struct BareLists {
    name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for BareLists
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = Bare<NamedCopies>;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

#[subscriber(BareLists { name: "stubs" })]
async fn ready_on_the_named_copy(order: &Order, ctx: &mut Context) -> HandlerOutcome {
    let _ = order.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_none() {
        HandlerOutcome::retry_after(RETRY_DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

#[subscriber(BareList { name: "slips" })]
async fn ready_on_the_copy(order: &Order, ctx: &mut Context) -> HandlerOutcome {
    let _ = order.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_none() {
        HandlerOutcome::retry_after(RETRY_DELAY)
    } else {
        HandlerOutcome::ack()
    }
}

#[tokio::test(start_paused = true)]
async fn a_bare_addressed_descriptor_gets_its_retry_copy_back() {
    let app = RustStream::new(AppInfo::new("bare", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(ready_on_the_copy));
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 1 })
        .to("slips")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("slips")
        .assert_called(2);
}

#[tokio::test(start_paused = true)]
async fn a_bare_addressed_descriptor_takes_the_publisher_the_mount_site_names() {
    let app = RustStream::new(AppInfo::new("bare", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(ready_on_the_copy).out_retry(MemoryPublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 2 })
        .to("slips")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("slips")
        .assert_called(2);
}

#[tokio::test(start_paused = true)]
async fn a_bare_named_descriptor_sends_its_retry_copy_where_the_mount_site_says() {
    let app =
        RustStream::new(AppInfo::new("bare", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(ready_on_the_named_copy)
                .out_retry(MemoryPublish)
                .to("stubs")
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 3 })
        .to("stubs")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("stubs")
        .assert_called(2);
}
