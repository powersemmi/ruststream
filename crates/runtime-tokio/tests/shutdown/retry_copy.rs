//! A `retry_after` copy the runtime publishes itself survives a graceful shutdown that comes
//! inside its delay.
//!
//! The runtime drops the original delivery when it arms the copy's timer, so a timer that dies
//! with the service loses the message. The subject is the shutdown sequence, which the test
//! harness does not run, so the app is started and shut down for real over `MemoryBroker`, and
//! the copy is read off the broker.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::common;
use crate::copies_elsewhere::CopiedSubscription;

use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use common::Order;
use futures::StreamExt;
use ruststream::Subscriber;
use ruststream::memory::prelude::*;
use tokio::sync::Notify;
use tokio::time::timeout;

/// How long the test waits for the copy.
const DEADLINE: Duration = Duration::from_secs(10);

/// Defers every delivery by `300 ms` and says so.
#[subscriber(CopiedSubscription::new(), workers(2))]
async fn retried(_order: &Order, ctx: &mut Context<'_, (), Arc<Notify>>) -> HandlerOutcome {
    ctx.state().notify_one();
    HandlerOutcome::retry_after(Duration::from_millis(300))
}

// Paused time: the delay cannot elapse before shutdown begins, so the copy is always still a
// timer when it does, and every wait below, shutdown included, fails at its deadline instead of
// hanging.
#[tokio::test(start_paused = true)]
async fn a_copy_pending_at_shutdown_is_published() {
    let broker = MemoryBroker::new();
    let mut copies = broker.subscribe("copies");
    let mut arrivals = pin!(copies.stream());
    let deferred = Arc::new(Notify::new());
    let state = Arc::clone(&deferred);
    let app = RustStream::new(AppInfo::new("retry", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(broker.clone(), |b| b.include(retried).out_retry(Publish));
    let running = app.start().await.expect("startup");
    broker
        .publisher()
        .message(&Order { id: 1 })
        .to("retried")
        .publish()
        .await
        .expect("publish");
    timeout(DEADLINE, deferred.notified())
        .await
        .expect("the handler defers the delivery");
    // Inside the delay: the original is already dropped, the copy is only a timer.
    timeout(DEADLINE, running.shutdown())
        .await
        .expect("shutdown waits for the copy, not forever")
        .expect("shutdown");
    let copy = timeout(DEADLINE, arrivals.next()).await;
    assert!(
        matches!(copy, Ok(Some(Ok(_)))),
        "the copy pending at shutdown was lost"
    );
}
