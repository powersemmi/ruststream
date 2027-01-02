//! A count of zero is refused once, at startup: the service does not start, and the error names
//! the subscription, the step and what to write. Nothing subscribes.

use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemorySubscriber};
use ruststream::runtime::{IntoSource, PollDiagnostics};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, RedeliveryAddress, RedeliveryAddressed, Subscribe, SubscriptionSource,
    subscriber,
};

use crate::common::Order;

const ZERO: usize = 0;

const fn zero() -> usize {
    0
}

#[subscriber("counts.single")]
async fn single(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("counts.batches")]
async fn batches(_orders: &[Order]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(MemorySource)]
async fn named_batches(_orders: &[Order]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("counts.const", workers(ZERO))]
async fn const_workers(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("counts.call", threads(zero()))]
async fn call_threads(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// A source that counts how often it is subscribed.
#[derive(Clone)]
struct Spy {
    opened: Arc<AtomicU32>,
}

impl IntoSource for Spy {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Spy {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "counts.spy"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        Subscribe::subscribe(connected, "counts.spy").await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Spy {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new("counts.spy")))
    }
}

fn info() -> AppInfo {
    AppInfo::new("counts", "0.1.0")
}

// The harness starts the app in place, on the test's own task.
#[allow(clippy::future_not_send)]
async fn refusal(app: impl App) -> String {
    match TestApp::start(app).await {
        Ok(_) => "the app started".to_owned(),
        Err(error) => error.to_string(),
    }
}

fn expected(subscription: &str, step: &str, reason: &str) -> String {
    format!(
        "subscription failed: subscription `{subscription}`: `{step}(0)` cannot be applied: \
         {reason}"
    )
}

const BATCH: &str = "a batch holds at least one message";
const WORKERS: &str = "at least one worker handles the deliveries; leave the step out to handle \
                       one at a time";
const THREADS: &str = "at least one thread handles the deliveries; leave the step out to handle \
                       one at a time";
const ATTEMPTS: &str =
    "a message is delivered at least once; write 1 to deliver it once and no more";

macro_rules! app_of {
    ($def:expr) => {
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| b.include($def))
    };
}

#[tokio::test]
async fn every_zero_count_is_refused_by_name() {
    let table = [
        (
            refusal(app_of!(batches.batch(0))).await,
            expected("counts.batches", "batch", BATCH),
        ),
        (
            refusal(app_of!(single.workers(0))).await,
            expected("counts.single", "workers", WORKERS),
        ),
        (
            refusal(app_of!(single.workers_by_key(0))).await,
            expected("counts.single", "workers_by_key", WORKERS),
        ),
        (
            refusal(app_of!(single.threads(0))).await,
            expected("counts.single", "threads", THREADS),
        ),
        (
            refusal(app_of!(single.threads_by_key(0))).await,
            expected("counts.single", "threads_by_key", THREADS),
        ),
        (
            refusal(app_of!(const_workers)).await,
            expected("counts.const", "workers", WORKERS),
        ),
        (
            refusal(app_of!(call_threads)).await,
            expected("counts.call", "threads", THREADS),
        ),
        (
            refusal(
                RustStream::new(info())
                    .with_broker(MemoryBroker::new(), |b| b.include(single).max_attempts(0)),
            )
            .await,
            expected("counts.single", "max_attempts", ATTEMPTS),
        ),
        (
            refusal(
                RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
                    b.include_router(Router::<MemoryBroker>::new().include(single.workers(0)))
                }),
            )
            .await,
            expected("counts.single", "workers", WORKERS),
        ),
    ];
    let (outcomes, wanted): (Vec<_>, Vec<_>) = table.into_iter().unzip();
    assert_eq!(outcomes, wanted);
}

#[tokio::test]
async fn a_zero_sampling_interval_is_refused_by_name() {
    let app = RustStream::new(info())
        .poll_diagnostics(
            PollDiagnostics::new()
                .threshold(Duration::from_millis(1))
                .sample_every(0),
        )
        .with_broker(MemoryBroker::new(), |b| b.include(single));
    assert_eq!(
        refusal(app).await,
        expected(
            "counts.single",
            "sample_every",
            "one poll in at least one is timed; write 1 to time every poll"
        )
    );
}

#[tokio::test]
async fn a_production_start_refuses_before_anything_subscribes() {
    let opened = Arc::new(AtomicU32::new(0));
    let spy = Spy {
        opened: Arc::clone(&opened),
    };
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(
            named_batches
                .name("counts.spy")
                .map_source(move |_| spy)
                .batch(0),
        )
    });
    let error = app.start().await.expect_err("the app is refused");
    assert_eq!(error.to_string(), expected("counts.spy", "batch", BATCH));
    assert_eq!(opened.load(Ordering::Relaxed), 0, "nothing subscribed");
}
