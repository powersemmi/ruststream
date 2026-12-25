//! Which `.then` and `.error` run when the outcome and the context both registered a pair.

use super::{Events, Job, RETRY_DELAY, RefuseNamed, cause};

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use ruststream::memory::prelude::*;
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::testing::TestApp;

use crate::copied_queue::Queue;

/// The first delivery of a job asks for a retry and registers both continuations on its outcome,
/// `.and_after(..)` first; the copy that comes back is acknowledged.
#[subscriber(Queue { name: "outcome-then-error" })]
async fn outcome_then_error(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> HandlerOutcome {
    let _ = job.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        return HandlerOutcome::ack();
    }
    let on_error = Arc::clone(&log);
    HandlerOutcome::retry_after(RETRY_DELAY)
        .and_after(async move { log.lock().expect("log").push("then".to_owned()) })
        .error(async move |failures: Failures| {
            for failed in failures {
                let (err, lost) = failed.into_parts();
                on_error.lock().expect("log").push(format!(
                    "error {} {}",
                    cause(&*err),
                    lost.destination()
                ));
            }
        })
}

/// The same pair on the outcome, `.error(..)` first.
#[subscriber(Queue { name: "outcome-error-then" })]
async fn outcome_error_then(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> HandlerOutcome {
    let _ = job.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        return HandlerOutcome::ack();
    }
    let on_error = Arc::clone(&log);
    HandlerOutcome::retry_after(RETRY_DELAY)
        .error(async move |failures: Failures| {
            for failed in failures {
                let (err, lost) = failed.into_parts();
                on_error.lock().expect("log").push(format!(
                    "error {} {}",
                    cause(&*err),
                    lost.destination()
                ));
            }
        })
        .and_after(async move { log.lock().expect("log").push("then".to_owned()) })
}

/// The pair from the context, `.then(..)` first.
#[subscriber(Queue { name: "context-then-error" })]
async fn context_then_error(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> HandlerOutcome {
    let _ = job.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        return HandlerOutcome::ack();
    }
    let on_error = Arc::clone(&log);
    ctx.after(HandlerOutcome::retry_after(RETRY_DELAY))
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
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// The pair from the context, `.error(..)` first.
#[subscriber(Queue { name: "context-error-then" })]
async fn context_error_then(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> HandlerOutcome {
    let _ = job.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        return HandlerOutcome::ack();
    }
    let on_error = Arc::clone(&log);
    ctx.after(HandlerOutcome::retry_after(RETRY_DELAY))
        .error(async move |failures: Failures| {
            for failed in failures {
                let (err, lost) = failed.into_parts();
                on_error.lock().expect("log").push(format!(
                    "error {} {}",
                    cause(&*err),
                    lost.destination()
                ));
            }
        })
        .then(async move { log.lock().expect("log").push("then".to_owned()) });
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// The four pair handlers over a broker whose retry copies reach the bus.
fn pairs_app(events: &Events) -> impl App {
    let events = events.clone();
    RustStream::new(AppInfo::new("pairs", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(events))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(outcome_then_error)
                .include(outcome_error_then)
                .include(context_then_error)
                .include(context_error_then)
        })
}

/// The four pair handlers over a broker that refuses every retry copy.
fn refusing_pairs_app(events: &Events) -> impl App {
    let events = events.clone();
    RustStream::new(AppInfo::new("pairs", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(events))
        .publish_layer(RefuseNamed(&PAIRS))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(outcome_then_error)
                .out_retry(Publish)
                .include(outcome_error_then)
                .out_retry(Publish)
                .include(context_then_error)
                .out_retry(Publish)
                .include(context_error_then)
                .out_retry(Publish)
        })
}

const PAIRS: [&str; 4] = [
    "outcome-then-error",
    "outcome-error-then",
    "context-then-error",
    "context-error-then",
];

/// A retry copy that reaches the bus runs the `.then` of the pair once and never the `.error`,
/// whichever way round the pair is written and from wherever it is registered.
#[tokio::test(start_paused = true)]
async fn a_published_copy_runs_only_then_in_every_form_of_the_pair() {
    for subject in PAIRS {
        let events = Events::default();
        let tb = TestApp::start(pairs_app(&events))
            .await
            .expect("harness start");
        tb.broker::<MemoryBroker>()
            .message(&Job { id: 1 })
            .to(subject)
            .publish()
            .await
            .expect("publish");
        tb.advance(RETRY_DELAY).await.expect("advance");

        assert_eq!(events.told(), ["then"], "{subject}");
        tb.broker::<MemoryBroker>()
            .subscriber(subject)
            .assert_called(2);
    }
}

/// A retry copy the broker refuses runs only the `.error` of the pair, once, with the error and
/// the message, and never the `.then`.
#[tokio::test(start_paused = true)]
async fn a_refused_copy_runs_only_error_in_every_form_of_the_pair() {
    for subject in PAIRS {
        let events = Events::default();
        let tb = TestApp::start(refusing_pairs_app(&events))
            .await
            .expect("harness start");
        tb.broker::<MemoryBroker>()
            .message(&Job { id: 1 })
            .to(subject)
            .publish()
            .await
            .expect("publish");
        tb.advance(RETRY_DELAY).await.expect("advance");

        assert_eq!(
            events.told(),
            [format!("error broker down {subject}")],
            "{subject}"
        );
        tb.broker::<MemoryBroker>()
            .subscriber(subject)
            .assert_called_once();
    }
}

/// An `.error` continuation that records `tag` for every failure it is told about.
macro_rules! tagged {
    ($log:expr, $tag:literal) => {{
        let log = Arc::clone($log);
        async move |failures: Failures| {
            for _ in failures {
                log.lock().expect("log").push($tag.to_owned());
            }
        }
    }};
}

/// Records `entry` in the log when the future runs.
fn note(log: &Arc<Mutex<Vec<String>>>, entry: &'static str) -> impl Future<Output = ()> + use<> {
    let log = Arc::clone(log);
    async move { log.lock().expect("log").push(entry.to_owned()) }
}

/// Registers a pair on the context, and returns an outcome with an `.error` of its own.
#[subscriber(Queue { name: "own-error" })]
async fn own_error(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> HandlerOutcome {
    let _ = job.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        return HandlerOutcome::ack();
    }
    ctx.after(HandlerOutcome::retry_after(RETRY_DELAY))
        .error(tagged!(&log, "context error"))
        .then(note(&log, "context then"));
    HandlerOutcome::retry_after(RETRY_DELAY).error(tagged!(&log, "outcome error"))
}

/// Registers three pairs for one outcome on the context.
#[subscriber(Queue { name: "three-pairs" })]
async fn three_pairs(
    job: &Job,
    ctx: &mut Context,
    State(log): State<Arc<Mutex<Vec<String>>>>,
) -> HandlerOutcome {
    let _ = job.id;
    if ctx.headers().get_str(RETRY_COUNT_HEADER).is_some() {
        return HandlerOutcome::ack();
    }
    ctx.after(HandlerOutcome::retry_after(RETRY_DELAY))
        .error(tagged!(&log, "first error"))
        .then(note(&log, "first then"));
    ctx.after(HandlerOutcome::retry_after(RETRY_DELAY))
        .error(tagged!(&log, "second error"));
    ctx.after(HandlerOutcome::retry_after(RETRY_DELAY))
        .error(tagged!(&log, "third error"))
        .then(note(&log, "third then"));
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// Runs one job through `subject` with its retry copy published or refused, and returns what the
/// continuations recorded.
async fn told_by(subject: &'static str, refused: &'static [&'static str]) -> Vec<String> {
    let events = Events::default();
    let startup = events.clone();
    let app = RustStream::new(AppInfo::new("precedence", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .publish_layer(RefuseNamed(refused))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(own_error)
                .out_retry(Publish)
                .include(three_pairs)
                .out_retry(Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to(subject)
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");
    let mut told = events.told();
    told.sort();
    told
}

/// The outcome's own `.error` wins over the one the context registered: the context's `.then`
/// stays, and runs whether or not the copy was published.
#[tokio::test(start_paused = true)]
async fn the_outcomes_error_replaces_the_context_errors_and_keeps_their_then() {
    assert_eq!(
        told_by("own-error", &["own-error"]).await,
        ["context then", "outcome error"]
    );
    assert_eq!(told_by("own-error", &[]).await, ["context then"]);
}

/// Of several pairs registered for one outcome, the first keeps its `.error`, and its `.then`
/// with it; every other pair keeps its `.then`, which runs whether or not the copy was
/// published.
#[tokio::test(start_paused = true)]
async fn the_first_pair_keeps_its_error_and_every_pair_its_then() {
    assert_eq!(
        told_by("three-pairs", &["three-pairs"]).await,
        ["first error", "third then"]
    );
    assert_eq!(
        told_by("three-pairs", &[]).await,
        ["first then", "third then"]
    );
}
