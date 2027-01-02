//! A retention bound of zero under `TestApp`: the broker keeps nothing, and the harness still sees
//! what the handlers did.

use std::error::Error;

use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use ruststream::{Outgoing, subscriber};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "retention.seen")]
struct Seen {
    id: u32,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Job {
    id: u32,
}

#[subscriber("retention.jobs", reply)]
async fn record(job: &Job) -> Seen {
    Seen { id: job.id }
}

#[subscriber("retention.seen")]
async fn on_seen(_seen: &Seen) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zero_bound_delivers_and_leaves_nothing_to_read_back() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("retention", "0.1.0"))
        .with_broker(MemoryBroker::retaining(Retention::Messages(0)), |b| {
            b.include(record).include(on_seen)
        });
    let tb = TestApp::start(app).await?;
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker
        .message(&Job { id: 7 })
        .to("retention.jobs")
        .publish()
        .await?;
    tb.settle().await?;

    broker
        .subscriber("retention.seen")
        .assert_called_once()
        .with(&Seen { id: 7 });
    broker
        .published::<Seen>("retention.seen")
        .assert_not_called();
    tb.shutdown().await?;
    Ok(())
}
