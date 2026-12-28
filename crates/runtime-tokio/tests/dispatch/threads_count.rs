//! Which count a cap reads on dedicated threads. `TestApp` runs `threads(n)` on the test's own
//! runtime, so these tests start the app itself.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::common::Order;

use std::future::ready;
use std::pin::pin;
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemorySubscriber};
use ruststream::runtime::IntoSource;
use ruststream::{
    AddressedCopies, Counted, CountsDeliveries, RedeliveryAddress, RedeliveryAddressed, Settle,
    Subscribe, Subscriber, SubscriptionSource,
};
use tokio::time::timeout;

/// How long a test waits for the dead letter.
const DEADLINE: Duration = Duration::from_secs(10);

/// A queue in a mode that keeps no count, although its deliveries report one.
#[derive(Debug, Clone)]
struct Uncounted(&'static str);

impl Uncounted {
    const fn new(name: &'static str) -> Self {
        Self(name)
    }
}

impl IntoSource for Uncounted {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Uncounted {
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

impl CountsDeliveries<ConnectedMemoryBroker> for Uncounted {
    fn uncounted(&self) -> Option<&'static str> {
        Some("this mode keeps no count")
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Uncounted {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.0)))
    }
}

#[subscriber(Uncounted::new("uncounted"), threads(1))]
async fn single(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(Uncounted::new("uncounted"), threads(1))]
async fn batched(_orders: &[Order]) -> HandlerOutcome {
    HandlerOutcome::retry()
}

/// Publishes one order, waits for its dead letter, and returns how many messages were published
/// to the queue: a requeue of the broker's own publishes none.
async fn published_until_dead(app: RustStream, broker: &MemoryBroker) -> usize {
    let mut dead = broker.subscribe("uncounted.dead");
    let mut queue = broker.subscribe("uncounted");
    let running = app.start().await.expect("startup");
    broker
        .publisher()
        .message(&Order { id: 1 })
        .to("uncounted")
        .publish()
        .await
        .expect("publish");
    timeout(DEADLINE, pin!(dead.stream()).next())
        .await
        .expect("the cap is reached")
        .expect("the broker is open")
        .expect("a dead letter");
    // Every copy was published before the dead letter was, so all of them wait here already.
    let mut published = 0;
    {
        let mut stream = pin!(queue.stream());
        while let Some(Some(Ok(message))) = stream.next().now_or_never() {
            // An unsettled delivery comes back, and would be counted again.
            message.ack().await.expect("ack");
            published += 1;
        }
    }
    running.shutdown().await.expect("shutdown");
    published
}

fn info() -> AppInfo {
    AppInfo::new("threads-count", "0.1.0")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dedicated_thread_counts_by_the_header_where_the_mode_keeps_no_count() {
    let broker = MemoryBroker::new();
    let app = RustStream::new(info()).with_broker(broker.clone(), |b| {
        b.include(single)
            .max_attempts(nonzero!(3u32))
            .dead_letter("uncounted.dead")
    });

    assert_eq!(published_until_dead(app, &broker).await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_on_a_dedicated_thread_counts_by_the_header_where_the_mode_keeps_no_count() {
    let broker = MemoryBroker::new();
    let app = RustStream::new(info()).with_broker(broker.clone(), |b| {
        b.include(batched.batch(nonzero!(1)))
            .max_attempts(nonzero!(3u32))
            .dead_letter("uncounted.dead")
    });

    assert_eq!(published_until_dead(app, &broker).await, 3);
}
