//! Retry copies on the compio runner: a publisher whose envelope has no headers still takes a
//! delayed copy, and a cap that nothing counts is refused at startup.

use std::error::Error;
use std::time::Duration;

use compio::runtime::Runtime;
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::HandlerOutcome;
use ruststream::runtime::compio::{App, AppInfo, RustStream};
use ruststream::testing::compio::TestApp;
use ruststream::{Outgoing, nonzero, subscriber};
use serde::{Deserialize, Serialize};

use super::bare::{BarePublish, Bus, ByNamePublish};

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
            .max_attempts(nonzero!(3u32))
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
        "subscription failed: subscription `jobs`: `max_attempts(3)` cannot be applied: nothing \
         counts the attempts. The broker's count: this subscription does not declare that the \
         broker counts its deliveries. The retry header: a retry copy to `bare.later` is sent \
         without headers. Name a publisher that writes headers with `.out_retry(policy)` after \
         the declaration, or remove the `.out_retry(..)` that names one without them. Or \
         subscribe in a mode in which the broker counts the deliveries itself, if the \
         subscription has one. Or, where the subscription reads the payload alone, read it in a \
         format with headers, if the broker offers one; no publisher named with `.out_retry(..)` \
         helps there. Or remove `.max_attempts(..)` and `.dead_letter(..)`: a dead letter needs \
         the count as a cap does"
    );
    Ok(())
}
