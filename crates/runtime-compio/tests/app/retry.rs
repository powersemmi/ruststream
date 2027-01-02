//! Retry copies on the compio runner: a publisher whose envelope has no headers still takes a
//! delayed copy, and a cap that nothing counts is refused at startup.

use std::error::Error;
use std::time::Duration;

use compio::runtime::Runtime;
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::HandlerOutcome;
use ruststream::runtime::compio::{App, AppInfo, RustStream};
use ruststream::testing::compio::TestApp;
use ruststream::{Outgoing, subscriber};
use serde::{Deserialize, Serialize};

use super::bare::{BarePublish, Bus, ByNamePublish, Raw};

const LATER: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "jobs")]
struct Job {
    id: u32,
}

#[subscriber(LocalMemorySource::new("jobs"))]
async fn on_job(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::retry_after(LATER)
}

fn uncapped() -> impl App {
    RustStream::new(AppInfo::new("jobs", "0.1.0"))
        .with_broker(Bus::new(), |b| b.include(on_job).out_retry(BarePublish))
}

fn capped_by_name() -> impl App {
    RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(Bus::new(), |b| {
        b.include(on_job)
            .max_retries(2)
            .out_retry(ByNamePublish)
            .to("bare.later")
    })
}

#[test]
fn a_delayed_copy_comes_back_over_a_publisher_without_headers() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::start(uncapped()).await?;
        let jobs = tb.broker::<Bus>();
        jobs.message(&Job { id: 7 }).publish().await?;
        tb.settle().await?;
        jobs.subscriber("jobs").assert_called(1);

        tb.advance(LATER).await?;
        jobs.subscriber("jobs")
            .assert_called(2)
            .with(&Job { id: 7 });
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_cap_nothing_counts_is_refused_at_startup() -> Result<(), Box<dyn Error>> {
    let error = Runtime::new()?
        .block_on(TestApp::start(capped_by_name()))
        .expect_err("nothing counts the attempts");

    assert_eq!(
        error.to_string(),
        "subscription failed: subscription `jobs`: `max_retries(2)` cannot be applied: nothing \
         counts the attempts. The broker's count: this subscription does not declare that the \
         broker counts its deliveries. The retry header: a retry copy to `bare.later` is sent \
         without headers. Name a publisher that writes headers with `.out_retry(policy)` after \
         the declaration, remove the `.out_retry(..)` that names one without them, or subscribe \
         in a mode in which the broker counts the deliveries itself, if the subscription has \
         one. Or declare `max_retries(0)`, which ends a message at its first failure and needs \
         no count, or remove `.max_retries(..)`"
    );
    Ok(())
}

#[subscriber(Raw::new("jobs"))]
async fn retries_raw(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::retry()
}

#[subscriber(LocalMemorySource::new("jobs.dead"))]
async fn see_dead(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Publishes one job and checks it was handed over once, and the dead letter took `dead` copies.
// compio runs the harness on the one thread that owns the app.
#[allow(clippy::future_not_send)]
async fn ends_at_once(app: impl App, dead: usize) -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(app).await?;
    let jobs = tb.broker::<Bus>();
    jobs.message(&Job { id: 7 }).publish().await?;
    tb.settle().await?;
    jobs.subscriber("jobs").assert_called(1);
    jobs.subscriber("jobs.dead").assert_called(dead);
    tb.shutdown().await?;
    Ok(())
}

// Each declaration allows no retry, so it needs no count of a subscription that reads the
// payload alone. The publisher of the dead letter refuses a header, so what arrives has none.
#[test]
fn no_retry_needs_no_count() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let lone = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(Bus::new(), |b| {
            b.include(retries_raw)
                .dead_letter("jobs.dead")
                .out_retry(BarePublish)
                .include(see_dead)
        });
        ends_at_once(lone, 1).await?;

        let capped = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(Bus::new(), |b| {
            b.include(retries_raw)
                .max_retries(0)
                .out_retry(ByNamePublish)
                .to("bare.later")
                .include(see_dead)
        });
        ends_at_once(capped, 0).await?;

        let both = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(Bus::new(), |b| {
            b.include(retries_raw)
                .max_retries(0)
                .dead_letter("jobs.dead")
                .out_retry(ByNamePublish)
                .to("bare.later")
                .include(see_dead)
        });
        ends_at_once(both, 1).await?;
        Ok(())
    })
}

#[test]
fn a_retry_needs_a_count_the_subscription_reads() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("jobs", "0.1.0"))
        .with_broker(Bus::new(), |b| b.include(retries_raw).max_retries(1));
    let error = Runtime::new()?
        .block_on(TestApp::start(app))
        .expect_err("nothing counts the attempts");

    assert_eq!(
        error.to_string(),
        "subscription failed: subscription `jobs`: `max_retries(1)` cannot be applied: nothing \
         counts the attempts. The broker's count: this subscription does not declare that the \
         broker counts its deliveries. The retry header: this subscription reads the payload \
         alone, so a count on a copy never comes back to it. Subscribe in a mode in which the \
         broker counts the deliveries itself, if the subscription has one, or read it in a \
         format with headers, if the broker offers one; no publisher named with \
         `.out_retry(..)` helps here. Or declare `max_retries(0)`, which ends a message at its \
         first failure and needs no count, or remove `.max_retries(..)`"
    );
    Ok(())
}

#[test]
fn a_delayed_retry_under_a_lone_dead_letter_goes_there_at_once() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let app = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(Bus::new(), |b| {
            b.include(on_job)
                .dead_letter("jobs.dead")
                .out_retry(BarePublish)
                .include(see_dead)
        });
        ends_at_once(app, 1).await
    })
}
