//! A cap whose retry copies leave through a publisher without headers, named at the mount site.

#[path = "../support/bare.rs"]
mod bare;

use bare::{BarePublish, Bus};
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::HandlerOutcome;
use ruststream::runtime::compio::{AppInfo, RustStream};
use ruststream::{Deserialized, nonzero, subscriber};

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[subscriber(LocalMemorySource::new("jobs"))]
async fn on_job(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::retry_after(std::time::Duration::from_secs(5))
}

fn main() {
    let _app = RustStream::new(AppInfo::new("jobs", "0.1.0")).with_broker(Bus::new(), |b| {
        b.include(on_job)
            .max_attempts(nonzero!(3u32))
            .out_retry(BarePublish)
    });
}
