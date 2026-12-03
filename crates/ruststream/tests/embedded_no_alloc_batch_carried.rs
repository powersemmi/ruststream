//! A batch handler taking `&[Row]`, a value type the subscription's batches lend, on the build
//! without `alloc` takes an `Out` slot and answers every row, and a reply the bus refuses reaches
//! the `.error` continuation once the batch is settled, all under an allocator that fails the
//! rowwork's own allocations.
//!
//! The apps build with no `recursion_limit` attribute, so a form that nests the futures of an app
//! deeper than the compiler's default limit fails this build.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::cell::Cell;
use std::error::Error;
use std::iter::once;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

use assert_no_alloc::AllocDisabler;
use futures::Stream;
use futures::executor::block_on;
use ruststream::codec::PostcardCodec;
use ruststream::memory::local::{
    LocalMemoryBroker, LocalMemoryBus, LocalMemoryPublish, LocalMemorySource,
};
use ruststream::runtime::{
    EmbeddedApp, Failures, HandlerOutcome, Mounts, Out, Outcomes, SubscriberSettings,
};
use ruststream::testing::Outcome;
use ruststream::testing::embedded::TestApp;
use ruststream::{Deserialized, OutSlot, Outgoing, Publisher, Serialized, subscriber};
use serde::Serialize;

#[path = "support/local_carrying.rs"]
mod local_carrying;

use local_carrying::{Row, Rows};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

/// The board's bus: each subscription holds four messages, waiting or in hand.
type Bus = LocalMemoryBroker<4>;

/// The stack a batch scenario is held to: the build without optimisation lays every row of the
/// settling out in full.
const STACK: usize = 8 * 1024 * 1024;

/// A message the test publishes, to the destination it names, as its bytes.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// The entry the handler writes to the audit log for each row: the row's id as its own bytes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "audit-log")]
struct Entry([u8; 1]);

/// The slot audit entries leave through.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// The answer to one row: postcard writes the id as its one byte.
#[derive(Outgoing, Serialize)]
#[outgoing(name = "answers")]
struct Verdict {
    id: u8,
}

/// An answer as the test reads it: its postcard bytes.
#[derive(Deserialized)]
struct Answer<'a>(&'a [u8]);

/// The id of the row that holds the handler.
const GATE: u8 = 0;

/// Holds the handler for a second of the mock clock on the gate, so the rows behind it make
/// one batch.
async fn hold_on_gate(rows: &[Row]) {
    if rows.iter().any(|row| row.id == GATE) {
        embassy_time::Timer::after(embassy_time::Duration::from_secs(1)).await;
    }
}

/// Writes one entry per row through the slot.
#[subscriber(Rows::new("rows"))]
async fn on_rows(rows: &[Row], Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    hold_on_gate(rows).await;
    for row in rows {
        if audit.message(&Entry([row.id])).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

/// Answers every row with its id.
#[subscriber(Rows::new("asks"), reply)]
async fn on_asked(rows: &[Row]) -> Outcomes<Verdict, 3> {
    hold_on_gate(rows).await;
    rows.iter().map(|row| Verdict { id: row.id }).collect()
}

/// Counts what a continuation was told.
#[derive(Clone, Default)]
struct Lost(Rc<Cell<u32>>);

/// Answers every row with its id, and tells the `.error` continuation the ids it lost, as the
/// digits of one number in the order it read them.
#[subscriber(Rows::new("lossy"), reply)]
async fn on_lossy(rows: &[Row], ctx: &mut Context<'_, (), Lost>) -> Outcomes<Verdict, 3> {
    hold_on_gate(rows).await;
    let lost = ctx.state().clone();
    if let Ok(after) = ctx.after(HandlerOutcome::ack()) {
        after.error(async move |failures: &Failures| {
            for failed in failures {
                let id = failed
                    .message()
                    .payload()
                    .and_then(|payload| payload.first().copied())
                    .map_or(0, u32::from);
                lost.0.set(lost.0.get() * 10 + id);
            }
        });
    }
    rows.iter().map(|row| Verdict { id: row.id }).collect()
}

/// Takes the answers.
#[subscriber(LocalMemorySource::new("answers"))]
async fn on_answers(answer: &Answer<'_>) -> HandlerOutcome {
    let _ = answer.0;
    HandlerOutcome::ack()
}

/// Holds its answer for an hour of the mock clock, so the answers subscription stays full.
#[subscriber(LocalMemorySource::new("answers"))]
async fn on_answers_stuck(answer: &Answer<'_>) -> HandlerOutcome {
    let _ = answer.0;
    embassy_time::Timer::after(embassy_time::Duration::from_secs(3600)).await;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn audit_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_rows.batch::<3>())
            .out(Audit, LocalMemoryPublish)
    })
}

#[ruststream::app(runtime = embassy)]
fn reply_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_answers)
            .include(on_asked.batch::<3>())
            .out_reply(LocalMemoryPublish)
            .codec(PostcardCodec)
    })
}

#[ruststream::app(runtime = embassy)]
fn lossy_app(bus: Bus) -> EmbeddedApp<impl Mounts<State = Lost>> {
    EmbeddedApp::new()
        .with_state(Lost::default())
        .with_broker(bus, |b| {
            b.include(on_answers_stuck)
                .include(on_lossy.batch::<3>())
                .out_reply(LocalMemoryPublish)
                .codec(PostcardCodec)
        })
}

/// Publishes the gate to `to`, then `rows` behind it, and lets the gate open: the rows
/// behind it arrive as one batch.
async fn publish_batch(
    tb: &TestApp,
    to: &str,
    rows: [&'static [u8]; 3],
) -> Result<(), Box<dyn Error>> {
    for row in once(&[GATE][..]).chain(rows) {
        tb.broker::<Bus>()
            .message(&Sent(row))
            .to(to)
            .publish()
            .await?;
    }
    tb.advance(Duration::from_secs(1)).await?;
    Ok(())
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

/// This test's bus for the slot scenario.
static AUDIT_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_batch_of_rows_publishes_through_its_slot_once_per_row_without_allocation()
-> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(audit_app(Bus::new(&AUDIT_BUS))).await?;
        publish_batch(&tb, "rows", [&[1], &[2], &[3]]).await?;

        let entries = tb.out::<Audit>().assert_called(4);
        assert_eq!(
            entries
                .messages()
                .iter()
                .map(|entry| entry.payload().to_vec())
                .collect::<Vec<_>>(),
            [vec![GATE], vec![1], vec![2], vec![3]],
            "the gate's entry first, then the batch's, one per row",
        );
        let bus = tb.broker::<Bus>();
        let outcomes = bus
            .subscriber("rows")
            .assert_batch_sizes(&[1, 3])
            .outcomes();
        assert!(
            outcomes.iter().all(|outcome| *outcome == Outcome::Ack),
            "every row is acknowledged: {outcomes:?}",
        );
        tb.shutdown().await?;
        Ok(())
    })
}

/// This test's bus for the reply scenario.
static REPLY_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_batch_of_rows_answers_every_row_once_in_the_order_of_the_batch_without_allocation()
-> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(reply_app(Bus::new(&REPLY_BUS))).await?;
        publish_batch(&tb, "asks", [&[1], &[2], &[3]]).await?;

        let bus = tb.broker::<Bus>();
        let answers = bus.subscriber("answers").received_raw();
        assert_eq!(
            answers.iter().map(|one| one.to_vec()).collect::<Vec<_>>(),
            [vec![GATE], vec![1], vec![2], vec![3]],
            "the gate answers first, then the batch, row by row",
        );
        bus.subscriber("asks").assert_batch_sizes(&[1, 3]);
        tb.shutdown().await?;
        Ok(())
    })
}

/// This test's bus for the scenario where the bus refuses replies.
static LOSSY_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn replies_to_rows_the_bus_refuses_reach_the_error_continuation_without_allocation()
-> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let lost = Lost::default();
        let shared = lost.clone();
        let tb = TestApp::with_state(lossy_app(Bus::new(&LOSSY_BUS)), move |_| shared).await?;
        // The stuck consumer holds the first of these, so the answers subscription has room for
        // two of the next four replies: the gate's and the batch's first.
        for body in [&[7][..], &[8]] {
            tb.broker::<Bus>()
                .message(&Sent(body))
                .to("answers")
                .publish()
                .await?;
        }
        publish_batch(&tb, "lossy", [&[1], &[2], &[3]]).await?;

        assert_eq!(
            lost.0.get(),
            23,
            "the reply at index 1 and the one behind it, in the order of the batch"
        );
        let bus = tb.broker::<Bus>();
        let outcomes = bus
            .subscriber("lossy")
            .assert_batch_sizes(&[1, 3])
            .outcomes();
        assert!(
            outcomes.iter().all(|outcome| *outcome == Outcome::Ack),
            "every row is acknowledged, whether or not its reply went out: {outcomes:?}",
        );
        tb.shutdown().await?;
        Ok(())
    })
}
