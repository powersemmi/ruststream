//! A reply that cannot be published: the context's pair and the `.error` of the outcome.

use super::{DownPublish, Events, Job, RETRY_DELAY, cause};

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use tokio::time::sleep;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema, Outgoing)]
#[outgoing(name = "answers")]
struct Answer {
    id: u32,
}

/// Answers a job; if the answer cannot be published, the context's pair says what happened.
#[subscriber("ask", reply)]
async fn ask(job: &Job, ctx: &mut Context, State(log): State<Arc<Mutex<Vec<String>>>>) -> Answer {
    let on_error = Arc::clone(&log);
    ctx.after(HandlerOutcome::ack())
        .then(async move { log.lock().expect("log").push("then".to_owned()) })
        .error(async move |failures: Failures| {
            for failed in failures {
                let (err, lost) = failed.into_parts();
                on_error.lock().expect("log").push(format!(
                    "error {} {}",
                    cause(&*err),
                    lost.destination()
                ));
            }
        });
    Answer { id: job.id }
}

/// A reply the broker refuses does not requeue the delivery: the handler runs once, the delivery
/// is acknowledged, and the context's `.error` runs with the reply that was lost.
#[tokio::test(start_paused = true)]
async fn a_failed_reply_runs_the_context_error_and_does_not_requeue() {
    let events = Events::default();
    let startup = events.clone();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(ask).out_reply(DownPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 4 })
        .to("ask")
        .publish()
        .await
        .expect("publish");
    tb.settle().await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("ask")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    assert_eq!(events.told(), ["error broker down answers"]);
}

/// A reply that is published runs the pair's `.then` and not its `.error`.
#[tokio::test(start_paused = true)]
async fn a_published_reply_runs_the_context_then_and_not_the_error() {
    let events = Events::default();
    let startup = events.clone();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .with_broker(MemoryBroker::new(), |b| b.include(ask));
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 4 })
        .to("ask")
        .publish()
        .await
        .expect("publish");
    tb.settle().await.expect("settle");

    assert_eq!(events.told(), ["then"]);
    tb.broker::<MemoryBroker>()
        .published::<Answer>("answers")
        .assert_called_once()
        .with(&Answer { id: 4 });
}

/// Answers a job; the continuation for a lost answer takes a moment to finish.
#[subscriber("slow-ask", reply)]
async fn slow_ask(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> Answer {
    ctx.after(HandlerOutcome::ack())
        .error(async move |failures: Failures| {
            for failed in failures {
                let (err, lost) = failed.into_parts();
                sleep(RETRY_DELAY).await;
                log.lock().expect("log").push(format!(
                    "error {} {}",
                    cause(&*err),
                    lost.destination()
                ));
            }
        });
    Answer { id: job.id }
}

/// A reply that fails while the app shuts down has its `.error` run before shutdown returns, as
/// a `.then` does.
#[tokio::test(start_paused = true)]
async fn the_error_continuation_of_a_failed_reply_runs_before_shutdown_returns() {
    let events = Events::default();
    let startup = events.clone();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(slow_ask).out_reply(DownPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 4 })
        .to("slow-ask")
        .publish()
        .await
        .expect("publish");
    tb.shutdown().await.expect("shutdown");

    assert_eq!(events.told(), ["error broker down answers"]);
}
