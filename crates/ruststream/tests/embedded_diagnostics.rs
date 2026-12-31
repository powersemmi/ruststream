//! What a device service's runtime says about a lost message or a continuation that never runs,
//! read from the `log` records the facade's `log` feature turns on, in a build without `alloc`.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::sync::{Mutex, Once, PoisonError};

use futures::executor::block_on;
use log::{Level, LevelFilter, Log, Metadata, Record};
use ruststream::diagnostics::LogLogger;
use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryBus, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, Failures, HandlerOutcome, SubscriberSettings};
use ruststream::testing::embedded::TestApp;
use ruststream::{Outgoing, Serialized, subscriber};

#[path = "support/embedded_batch.rs"]
mod embedded_batch;
#[path = "embedded_refused_reply/mod.rs"]
mod refused_reply;
#[path = "embedded_unacknowledged/mod.rs"]
mod unacknowledged;

use embedded_batch::on_big_stack;
use refused_reply::{Job, Tight, quoted_app, refuse_a_reply};

/// Keeps the warnings and errors the framework logs, as text.
struct Records(Mutex<Vec<String>>);

impl Log for Records {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Warn
    }

    fn log(&self, record: &Record<'_>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!(
                "{} {}: {}",
                record.level(),
                record.target(),
                record.args()
            ));
    }

    fn flush(&self) {}
}

/// The process's one logger: the `log` crate takes a single one.
static RECORDS: Records = Records(Mutex::new(Vec::new()));

/// Routes the framework's records into [`RECORDS`], once.
fn record() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        log::set_logger(&RECORDS).expect("no other logger in this binary");
        log::set_max_level(LevelFilter::Warn);
    });
}

/// The records that mention `subscription`.
fn about(subscription: &str) -> Vec<String> {
    let needle = format!("subscription={subscription}");
    RECORDS
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|line| line.contains(&needle))
        .cloned()
        .collect()
}

/// The bus of the refused-reply scenario.
static TIGHT_BUS: LocalMemoryBus<1> = LocalMemoryBus::new();

#[test]
fn a_reply_the_bus_refuses_is_logged_with_its_subscription_and_message_type()
-> Result<(), Box<dyn Error>> {
    record();
    block_on(refuse_a_reply(
        quoted_app(Tight::new(&TIGHT_BUS)).logger(LogLogger),
    ))?;

    let lines = about("quoted");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("WARN ruststream::dispatch:"),
        "{lines:?}"
    );
    assert!(lines[0].contains("publishing the message failed and is not repeated; the message is lost unless the broker took it"), "{lines:?}");
    assert!(lines[0].contains("destination=answers"), "{lines:?}");
    assert!(
        lines[0].contains("message_type=embedded_diagnostics::refused_reply::Answer"),
        "{lines:?}"
    );
    Ok(())
}

/// Takes the jobs that arrived together and asks for a reaction to a failed copy, which a batch
/// route cannot give.
#[subscriber(LocalMemorySource::new("batched"))]
async fn on_batched(jobs: &[Job<'_>]) -> HandlerOutcome {
    let _ = jobs.len();
    HandlerOutcome::drop().error(async |_failures: &Failures| {})
}

/// A job for the batch.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "batched")]
struct Batched(&'static [u8]);

/// The bus of the batch scenario.
static BATCH_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn an_error_on_a_batch_outcome_is_logged_as_never_running() -> Result<(), Box<dyn Error>> {
    record();
    on_big_stack(async || {
        let app = EmbeddedApp::new()
            .logger(LogLogger)
            .with_broker(LocalMemoryBroker::<4>::new(&BATCH_BUS), |b| {
                b.include(on_batched.batch::<3>())
            });
        let tb = TestApp::start(app).await?;
        for _ in 0..3 {
            tb.broker::<LocalMemoryBroker<4>>()
                .message(&Batched(b"job"))
                .publish()
                .await?;
        }
        tb.shutdown().await?;
        Ok(())
    })?;

    // One warning per delivered batch, however the bus groups the three jobs.
    let lines = about("batched");
    assert!(!lines.is_empty(), "{lines:?}");
    assert!(
        lines
            .iter()
            .all(|line| line.contains("the continuation never runs")),
        "{lines:?}"
    );
    Ok(())
}

#[test]
fn an_acknowledgement_the_transport_reports_unsupported_is_logged_with_its_subscription()
-> Result<(), Box<dyn Error>> {
    record();
    block_on(unacknowledged::run(LogLogger))?;

    let lines = about("readings");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("WARN ruststream::dispatch:"),
        "{lines:?}"
    );
    assert!(lines[0].contains("ack / nack failed"), "{lines:?}");
    assert!(
        lines[0].contains("error=acknowledgement is not supported by this broker"),
        "{lines:?}"
    );
    Ok(())
}
