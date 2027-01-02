//! A count of zero is refused at startup on the compio runner as on tokio: the service does not
//! start, and the error names the subscription, the step and what to write.

use std::future::ready;

use compio::runtime::Runtime;
use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::compio::{App, AppInfo, Cores, RustStream, RustStreamError};
use ruststream::runtime::{HandlerOutcome, SubscriberSettings};
use ruststream::subscriber;
use ruststream::testing::compio::TestApp;
use serde::Deserialize;

#[derive(Deserialize)]
struct Job;

#[subscriber(LocalMemorySource::new("jobs"))]
async fn on_job(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(LocalMemorySource::new("batches"))]
async fn on_jobs(_jobs: &[Job]) -> HandlerOutcome {
    HandlerOutcome::ack()
}

macro_rules! app_of {
    ($def:expr) => {
        RustStream::new(AppInfo::new("jobs", "0.1.0"))
            .with_broker(LocalMemoryBroker::<8>::new(), |b| b.include($def))
    };
}

fn refusal(app: impl App) -> String {
    let outcome = Runtime::new()
        .expect("a runtime")
        .block_on(TestApp::start(app));
    match outcome {
        Ok(_) => "the app started".to_owned(),
        Err(error) => error.to_string(),
    }
}

const THREADS: &str = "subscription failed: subscription `jobs`: `threads(0)` cannot be applied: \
                       at least one thread handles the deliveries; leave the step out to handle \
                       one at a time";

#[test]
fn every_zero_count_is_refused_by_name() {
    let table = [
        (
            refusal(app_of!(on_jobs.batch(0))),
            "subscription failed: subscription `batches`: `batch(0)` cannot be applied: a batch \
             holds at least one message",
        ),
        (
            refusal(app_of!(on_job.workers(0))),
            "subscription failed: subscription `jobs`: `workers(0)` cannot be applied: at least \
             one worker handles the deliveries; leave the step out to handle one at a time",
        ),
        (refusal(app_of!(on_job.threads(0))), THREADS),
    ];
    for (outcome, wanted) in table {
        assert_eq!(outcome, wanted);
    }
}

#[test]
fn the_cores_of_a_production_run_refuse_a_zero_thread_mount_too() {
    let error = app_of!(on_job.threads(0))
        .run_until(Cores::new(2).without_signals(), ready(()))
        .expect_err("the app is refused");
    assert_eq!(error.to_string(), THREADS);
}

#[test]
fn a_service_on_no_core_is_refused_before_it_is_placed() {
    let error = app_of!(on_job.threads(1))
        .run(Cores::new(0))
        .expect_err("the app is refused");
    assert!(matches!(error, RustStreamError::Cores(_)), "{error:?}");
    assert_eq!(
        error.to_string(),
        "a core failed: no core to run on: name at least one core, or take `Cores::available()`"
    );
}
