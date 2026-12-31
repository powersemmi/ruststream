//! What a handler leaves for after the settlement runs once the broker has answered: a
//! subscription whose acks take a minute shows that nothing starts while one is on its way.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
#![cfg(all(feature = "json", feature = "tokio"))]

use std::convert::Infallible;
use std::future::ready;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::join;
use futures::{Stream, StreamExt};
use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use ruststream::{
    AckError, AddressedCopies, Buffered, RedeliveryAddress, RedeliveryAddressed, Settle, Subscribe,
    Subscriber, SubscriptionSource,
};
use tokio::time;

use crate::common::Order;

/// How long the broker takes to answer an ack. The clock is paused, so it moves only once
/// everything else that can run has run.
const ACK_TIME: Duration = Duration::from_secs(60);

/// What happened, in order.
type Log = Arc<Mutex<Vec<&'static str>>>;

fn note(log: &Log, entry: &'static str) {
    log.lock().expect("log").push(entry);
}

/// The in-memory subscription to `orders`, its acks slow and written to the log once answered.
#[derive(Debug, Clone, Default)]
struct SlowAcks {
    log: Log,
}

impl<C: Subscribe> SubscriptionSource<C> for SlowAcks
where
    C::Subscriber: Subscriber,
{
    type Subscriber = SlowSubscriber<C::Subscriber>;
    type Copies = AddressedCopies;

    // The returned lifetime is fixed by the trait, so it cannot be narrowed to `&'static str`.
    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "orders"
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(SlowSubscriber {
            inner: connected.subscribe("orders").await?,
            log: self.log,
        })
    }
}

impl<C: Subscribe> RedeliveryAddressed<C> for SlowAcks
where
    C::Subscriber: Subscriber,
{
    fn redelivery_address(
        &self,
        _connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        ready(Ok(RedeliveryAddress::new("orders")))
    }
}

struct SlowSubscriber<S> {
    inner: S,
    log: Log,
}

impl<S: Subscriber> Subscriber for SlowSubscriber<S> {
    type Message = SlowMessage<S::Message>;
    type Error = S::Error;

    const READS_HEADERS: bool = S::READS_HEADERS;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        let log = Arc::clone(&self.log);
        self.inner.stream().map(move |item| {
            item.map(|inner| SlowMessage {
                inner,
                log: Arc::clone(&log),
            })
        })
    }
}

struct SlowMessage<M> {
    inner: M,
    log: Log,
}

impl<M: IncomingMessage> IncomingMessage for SlowMessage<M> {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }
}

impl<M: Settle> Settle for SlowMessage<M> {
    async fn ack(self) -> Result<(), AckError> {
        time::sleep(ACK_TIME).await;
        note(&self.log, "acked");
        self.inner.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        self.inner.nack(requeue).await
    }
}

/// Leaves a continuation.
#[subscriber(SlowAcks::default())]
async fn continued(_order: &Order, ctx: &mut Context<'_, (), Log>) -> HandlerOutcome {
    let log = Arc::clone(ctx.state());
    HandlerOutcome::ack().and_after(async move { note(&log, "continuation") })
}

/// Registers a hook on the ack.
#[subscriber(SlowAcks::default())]
async fn hooked(_order: &Order, ctx: &mut Context<'_, (), Log>) -> HandlerOutcome {
    let log = Arc::clone(ctx.state());
    ctx.after_ack(async move { note(&log, "hook") });
    HandlerOutcome::ack()
}

/// Leaves one continuation for the whole batch.
#[subscriber(Buffered::<SlowAcks>::new(SlowAcks::default()))]
async fn batch_continued(_orders: &[Order], ctx: &mut Context<'_, (), Log>) -> HandlerOutcome {
    let log = Arc::clone(ctx.state());
    HandlerOutcome::ack().and_after(async move { note(&log, "continuation") })
}

/// Starts `service`, sends it two orders at once and returns what happened.
async fn two_orders(log: &Log, service: impl App<State = Log>) -> Vec<&'static str> {
    let tb = TestApp::start(service).await.expect("startup");
    let (first, second) = join(
        tb.message(&Order { id: 1 }).to("orders").publish(),
        tb.message(&Order { id: 2 }).to("orders").publish(),
    )
    .await;
    first.expect("publish");
    second.expect("publish");
    tb.shutdown().await.expect("shutdown");
    log.lock().expect("log").clone()
}

/// The service whose state is `log`.
macro_rules! service {
    ($log:expr, $mount:expr) => {{
        let state = Arc::clone($log);
        RustStream::new(AppInfo::new("after-settlement", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(state))
            .with_broker(MemoryBroker::new(), $mount)
    }};
}

#[tokio::test(start_paused = true)]
async fn a_continuation_waits_for_the_ack_of_its_delivery() {
    let log = Log::default();
    let source = SlowAcks {
        log: Arc::clone(&log),
    };
    let app = service!(&log, |b| b.include(continued.map_source(|_| source)));
    assert_eq!(
        two_orders(&log, app).await,
        ["acked", "continuation", "acked", "continuation"]
    );
}

#[tokio::test(start_paused = true)]
async fn an_ack_hook_waits_for_the_ack_of_its_delivery() {
    let log = Log::default();
    let source = SlowAcks {
        log: Arc::clone(&log),
    };
    let app = service!(&log, |b| b.include(hooked.map_source(|_| source)));
    assert_eq!(
        two_orders(&log, app).await,
        ["acked", "hook", "acked", "hook"]
    );
}

#[tokio::test(start_paused = true)]
async fn the_continuation_of_a_batch_waits_for_the_ack_of_every_element() {
    let log = Log::default();
    let source = SlowAcks {
        log: Arc::clone(&log),
    };
    let app = service!(&log, |b| b.include(
        batch_continued
            .batch(nonzero!(2))
            .map_source(|_| Buffered::new(source))
    ));
    assert_eq!(
        two_orders(&log, app).await,
        ["acked", "acked", "continuation"]
    );
}
