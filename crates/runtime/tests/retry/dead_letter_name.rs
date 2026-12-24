//! The name of a declared dead letter under a retry transform that names the copies: `dead_letter`
//! decides where the spent delivery goes, and the transform keeps naming the copies that go back to
//! the subscription.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use super::shape::{Filter, ToOriginalTopic};
use crate::common;

use std::convert::Infallible;
use std::error::Error;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::Order;
use futures::future::join_all;
use ruststream::memory::{MemoryBroker, MemoryPublish};
use ruststream::runtime::{
    AppInfo, Failures, HandlerOutcome, Outgoing, PublishLayer, PublishNext, PublishPipeline,
    Router, RustStream, SubscriberSettings,
};
use ruststream::testing::TestApp;
use ruststream::{Buffered, Publisher, nonzero, subscriber};

const RETRY_DELAY: Duration = Duration::from_secs(5);

/// Never ready, and asks for the delivery back later.
#[subscriber(Filter { name: "gauges" })]
async fn never_ready_later(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// Never ready, and asks for the delivery back at once.
#[subscriber(Filter { name: "meters" })]
async fn never_ready_now(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::retry()
}

/// The copies below the cap go back where the transform sends them, and the delivery at the cap
/// goes to the declared destination, with everything else the transform wrote on it.
#[tokio::test(start_paused = true)]
async fn the_cap_dead_letters_under_the_declared_name() {
    let app =
        RustStream::new(AppInfo::new("dead", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::<MemoryBroker>::new()
                    .include(never_ready_later)
                    .max_attempts(nonzero!(3u32))
                    .dead_letter("gauges.dead")
                    .out_retry(MemoryPublish)
                    .transform(ToOriginalTopic)
                    .build(),
            )
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 1 })
        .to("gauges")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("gauges")
        .assert_called(3);
    tb.broker::<MemoryBroker>()
        .published::<Order>("gauges.dead")
        .assert_called_once()
        .with(&Order { id: 1 })
        .with_header("x-named-for", "gauges");
}

/// With no cap every copy is a dead letter, the immediate one included.
#[tokio::test]
async fn a_dead_letter_without_a_cap_keeps_its_declared_name() {
    let app =
        RustStream::new(AppInfo::new("dead", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::<MemoryBroker>::new()
                    .include(never_ready_now)
                    .dead_letter("meters.dead")
                    .out_retry(MemoryPublish)
                    .transform(ToOriginalTopic)
                    .build(),
            )
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 2 })
        .to("meters")
        .publish()
        .await
        .expect("publish");

    tb.broker::<MemoryBroker>()
        .subscriber("meters")
        .assert_called_once();
    tb.broker::<MemoryBroker>()
        .published::<Order>("meters.dead")
        .assert_called_once()
        .with(&Order { id: 2 })
        .with_header("x-named-for", "meters");
}

type BatchedReadings = Buffered<Filter>;

/// Acknowledges every reading but the second, which asks to come back.
#[subscriber(BatchedReadings::new(Filter { name: "readings" }))]
async fn all_but_the_second(orders: &[Order]) -> Vec<HandlerOutcome> {
    orders
        .iter()
        .map(|order| {
            if order.id == 2 {
                HandlerOutcome::retry()
            } else {
                HandlerOutcome::ack()
            }
        })
        .collect()
}

#[tokio::test]
async fn a_spent_element_of_a_batch_is_dead_lettered_under_the_declared_name() {
    let app =
        RustStream::new(AppInfo::new("dead", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::<MemoryBroker>::new()
                    .include(all_but_the_second.batch(nonzero!(3)))
                    .dead_letter("readings.dead")
                    .out_retry(MemoryPublish)
                    .transform(ToOriginalTopic)
                    .build(),
            )
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    // Published together, so they reach the subscription as one batch.
    join_all([1, 2, 3].map(async |id| {
        tb.message(&Order { id })
            .to("readings")
            .publish()
            .await
            .expect("publish");
    }))
    .await;

    tb.broker::<MemoryBroker>()
        .subscriber("readings")
        .assert_batch_sizes(&[3]);
    tb.broker::<MemoryBroker>()
        .published::<Order>("readings.dead")
        .assert_called_once()
        .with(&Order { id: 2 });
}

/// The names an app's publish side was told, in order.
#[derive(Debug, Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Seen {
    fn push(&self, line: String) {
        self.0.lock().expect("log").push(line);
    }
}

/// Refuses every publish, after noting the name it was about to leave under.
#[derive(Debug, Clone)]
struct Refusing(Seen);

impl PublishLayer for Refusing {
    // The trait's method is async, and a refusal has nothing to wait for.
    #[allow(clippy::unused_async_trait_impl)]
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        _next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        self.0.push(format!("layer {}", out.name()));
        Err("refused".into())
    }
}

/// Asks to come back at once, and notes where the copy it lost was bound for.
#[subscriber(Filter { name: "alarms" })]
async fn watches_its_copy(order: &Order, ctx: &mut Context<'_, (), Seen>) -> HandlerOutcome {
    let _ = order.id;
    let seen = ctx.state().clone();
    HandlerOutcome::retry().error(async move |failures: Failures| {
        for failed in failures {
            seen.push(format!("error {}", failed.message().destination()));
        }
    })
}

#[tokio::test]
async fn the_apps_publish_side_is_told_the_declared_name() {
    let seen = Seen::default();
    let startup = seen.clone();
    let app = RustStream::new(AppInfo::new("dead", "0.1.0"))
        .publish_layer(Refusing(seen.clone()))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(watches_its_copy)
                .dead_letter("alarms.dead")
                .out_retry(MemoryPublish)
                .transform(ToOriginalTopic)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 4 })
        .to("alarms")
        .publish()
        .await
        .expect("publish");

    assert_eq!(
        *seen.0.lock().expect("log"),
        ["layer alarms.dead", "error alarms.dead"]
    );
}
