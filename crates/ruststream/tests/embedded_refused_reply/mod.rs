//! A reply the bus has no room for, on the embedded runner: the scenario both diagnostics suites
//! run, each with the logger it selects.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::time::Duration;

use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts};
use ruststream::testing::embedded::TestApp;
use ruststream::{Deserialized, Outgoing, Serialized, subscriber};

/// A job, as its bytes.
#[derive(Deserialized)]
pub(crate) struct Job<'a>(pub(crate) &'a [u8]);

/// A request for the board, and the reply the board cannot place.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "quoted")]
struct Quote(&'static [u8]);

#[derive(Outgoing, Serialized)]
#[outgoing(name = "answers")]
struct Answer(&'static [u8]);

/// Holds its delivery for an hour of the clock, so the answers subscription of one message stays
/// full.
#[subscriber(LocalMemorySource::new("answers"))]
async fn on_stuck(held: &Job<'_>) -> HandlerOutcome {
    let _ = held.0;
    embassy_time::Timer::after(embassy_time::Duration::from_secs(3600)).await;
    HandlerOutcome::ack()
}

/// Answers a quote to a bus that is full, with no `.error` to take the refused answer.
#[subscriber(LocalMemorySource::new("quoted"), reply)]
async fn on_quote(quote: &Job<'_>) -> Answer {
    let _ = quote.0;
    Answer(b"yes")
}

/// A subscription of one message, so the answers can fill it.
pub(crate) type Tight = LocalMemoryBroker<1>;

/// The app of the scenario, with no logger selected.
pub(crate) fn quoted_app(bus: Tight) -> EmbeddedApp<impl Mounts<State = ()>> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_stuck)
            .include(on_quote)
            .out_reply(LocalMemoryPublish)
    })
}

/// Runs `app`, built by [`quoted_app`], through the quote whose answer the bus refuses.
pub(crate) async fn refuse_a_reply<Built: Mounts<State = ()> + 'static>(
    app: EmbeddedApp<Built>,
) -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(app).await?;
    // The first answer fills the one slot of the answers subscription for good.
    tb.broker::<Tight>()
        .message(&Answer(b"x"))
        .publish()
        .await?;
    tb.broker::<Tight>().message(&Quote(b"?")).publish().await?;
    tb.advance(Duration::from_secs(1)).await?;
    tb.shutdown().await?;
    Ok(())
}
