//! A handler body on the build without `alloc` publishes a typed value through an `Out` slot: the
//! slot a mount names a slice codec for, and the slot it names none for, which takes the build's
//! default codec. A handler of one message and a batch handler do it alike, under an allocator
//! that fails the framework's own allocations.
//!
//! The build's slice codecs decide the default: `postcard` alone selects `PostcardCodec`, and
//! `json-core` beside it selects `JsonCoreCodec`. `just test-no-alloc` runs this test under both.
//! The named slot always names `PostcardCodec`; with `json-core` on, the default is JSON, so that
//! run is the one that tells a slot's own codec apart from the default (with `postcard` alone the
//! two coincide).

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::thread;

use assert_no_alloc::AllocDisabler;
use futures::executor::block_on;
use ruststream::codec::PostcardCodec as Named;
use ruststream::memory::local::{
    LocalMemoryBroker, LocalMemoryBus, LocalMemoryPublish, LocalMemorySource,
};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Out, SubscriberSettings};
use ruststream::testing::embedded::TestApp;
use ruststream::{OutSlot, Outgoing, Publisher, subscriber};
use serde::{Deserialize, Serialize};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// The bus of the scenario of one message.
static SINGLE_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// The bus of the batch scenario.
static BATCH_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// The stack a batch scenario is held to: the build without optimisation lays every frame of the
/// settling out in full.
const STACK: usize = 8 * 1024 * 1024;

/// An ask, encoded and decoded by the build's default codec.
#[derive(Serialize, Deserialize, Outgoing)]
struct Ask {
    id: u8,
}

/// The audit entry for an ask, a value the slot's codec encodes.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "audit-log")]
struct Entry {
    id: u8,
}

/// The ledger line for an ask, a value the build's default codec encodes.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "ledger")]
struct Line {
    id: u8,
}

/// The slot audit entries leave through; its mount names the codec.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// The slot ledger lines leave through; its mount names no codec.
#[derive(OutSlot)]
#[publishes(Line)]
struct Ledger;

/// The bytes `Entry { id: 5 }` leaves as under the codec its slot names, `PostcardCodec`.
const ENTRY_FIVE: &[u8] = &[5];

/// The bytes `Line { id: 5 }` leaves as under the codec the build selects.
#[cfg(feature = "json-core")]
const LINE_FIVE: &[u8] = br#"{"id":5}"#;
#[cfg(not(feature = "json-core"))]
const LINE_FIVE: &[u8] = &[5];

/// Writes an audit entry and a ledger line for the ask.
#[subscriber(LocalMemorySource::new("asks"))]
async fn on_ask(
    ask: &Ask,
    Out(audit): Out<impl Publisher, Audit>,
    Out(ledger): Out<impl Publisher, Ledger>,
) -> HandlerOutcome {
    let entry = audit.message(&Entry { id: ask.id }).publish().await;
    let line = ledger.message(&Line { id: ask.id }).publish().await;
    match (entry, line) {
        (Ok(()), Ok(())) => HandlerOutcome::ack(),
        _ => HandlerOutcome::retry(),
    }
}

#[ruststream::app(runtime = embassy)]
fn single_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_ask)
            .out(Audit, LocalMemoryPublish)
            .codec(Named)
            .out(Ledger, LocalMemoryPublish)
    })
}

#[test]
fn a_handler_publishes_typed_values_through_its_slots_without_allocation()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(single_app(Bus::new(&SINGLE_BUS))).await?;
        tb.broker::<Bus>()
            .message(&Ask { id: 5 })
            .to("asks")
            .publish()
            .await?;

        tb.out::<Audit>()
            .assert_called_once()
            .decoded_as::<Entry>()
            .with_codec(&Named, &Entry { id: 5 })
            .with_raw(ENTRY_FIVE);
        tb.out::<Ledger>()
            .assert_called_once()
            .decoded_as::<Line>()
            .with(&Line { id: 5 })
            .with_raw(LINE_FIVE);
        tb.shutdown().await?;
        Ok(())
    })
}

/// Writes an audit entry and a ledger line per ask of the batch.
#[subscriber(LocalMemorySource::new("asks"))]
async fn on_asks(
    asks: &[Ask],
    Out(audit): Out<impl Publisher, Audit>,
    Out(ledger): Out<impl Publisher, Ledger>,
) -> HandlerOutcome {
    for ask in asks {
        let entry = audit.message(&Entry { id: ask.id }).publish().await;
        let line = ledger.message(&Line { id: ask.id }).publish().await;
        if entry.is_err() || line.is_err() {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn batch_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_asks.batch::<2>())
            .out(Audit, LocalMemoryPublish)
            .codec(Named)
            .out(Ledger, LocalMemoryPublish)
    })
}

/// Runs a scenario on a thread of the stack [`STACK`].
fn on_big_stack(
    scenario: impl AsyncFnOnce() -> Result<(), Box<dyn Error>> + Send + 'static,
) -> Result<(), Box<dyn Error>> {
    thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || block_on(scenario()).map_err(|err| err.to_string()))?
        .join()
        .map_err(|_| "the batch scenario panicked")??;
    Ok(())
}

#[test]
fn a_batch_handler_publishes_typed_values_through_its_slots_without_allocation()
-> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(batch_app(Bus::new(&BATCH_BUS))).await?;
        for id in [1, 2] {
            tb.broker::<Bus>()
                .message(&Ask { id })
                .to("asks")
                .publish()
                .await?;
        }

        let entries = tb.out::<Audit>().assert_called(2).decoded_as::<Entry>();
        assert_eq!(
            entries.decoded_with(&Named),
            [Entry { id: 1 }, Entry { id: 2 }]
        );
        let lines = tb.out::<Ledger>().assert_called(2).decoded_as::<Line>();
        assert_eq!(lines.decoded(), [Line { id: 1 }, Line { id: 2 }]);
        tb.shutdown().await?;
        Ok(())
    })
}
