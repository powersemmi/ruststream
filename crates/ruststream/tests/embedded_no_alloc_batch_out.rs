//! A batch handler on the build without `alloc` takes `Out` slots: it publishes through them once
//! per publish, and the harness records each under its slot, all under an allocator that fails the
//! framework's own allocations.
//!
//! The app builds with no `recursion_limit` attribute, so a batch `Out` form that nests the futures
//! of an app deeper than the compiler's default limit fails this build.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;

use assert_no_alloc::AllocDisabler;
use ruststream::codec::PostcardCodec;
use ruststream::memory::local::{
    LocalMemoryBroker, LocalMemoryBus, LocalMemoryPublish, LocalMemorySource,
};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Out, SubscriberSettings};
use ruststream::testing::Outcome;
use ruststream::testing::embedded::TestApp;
use ruststream::{OutSlot, Outgoing, Publisher, Serialized, subscriber};
use serde::Deserialize;

#[path = "support/embedded_batch.rs"]
mod embedded_batch;

use embedded_batch::{on_big_stack, publish_gated};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

/// The board's bus: each subscription holds four messages, waiting or in hand.
type Bus = LocalMemoryBroker<4>;

/// This test's bus.
static BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// An ask, decoded by the codec; `0` holds the handler for a second.
#[derive(Deserialize)]
struct Ask {
    id: u8,
}

/// The entry the handler writes to the audit log for each ask: the ask's id as its own bytes, which
/// the codec-free slot sends as they are.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "audit-log")]
struct Entry([u8; 1]);

/// The slot audit entries leave through.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// A message the test publishes, to the destination it names: postcard bytes, so `[id]` is an ask.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// The id of the ask that holds the handler.
const GATE: u8 = 0;

/// Writes one entry per ask through the slot.
#[subscriber(LocalMemorySource::new("asks"))]
async fn on_asks(asks: &[Ask], Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    if asks.iter().any(|ask| ask.id == GATE) {
        embassy_time::Timer::after(embassy_time::Duration::from_secs(1)).await;
    }
    for ask in asks {
        if audit.message(&Entry([ask.id])).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

/// The byte a board's books start from, chosen where its handler is mounted.
trait Ledger: 'static {
    const BASE: u8;
}

/// The boiler's books.
struct Boiler;

impl Ledger for Boiler {
    const BASE: u8 = 100;
}

/// The slot the books are written through.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Books;

/// The slot the copies of the books are written through.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Copies;

/// Writes every ask to the books and to their copy.
#[subscriber(LocalMemorySource::new("asks"))]
async fn on_booked<L: Ledger>(
    asks: &[Ask],
    Out(books): Out<impl Publisher, Books>,
    Out(copies): Out<impl Publisher, Copies>,
) -> HandlerOutcome {
    if asks.iter().any(|ask| ask.id == GATE) {
        embassy_time::Timer::after(embassy_time::Duration::from_secs(1)).await;
    }
    for ask in asks {
        let entry = Entry([L::BASE + ask.id]);
        if books.message(&entry).publish().await.is_err()
            || copies.message(&entry).publish().await.is_err()
        {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

fn booked_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_booked::<Boiler>.batch::<3>())
            .out(Books, LocalMemoryPublish)
            .out(Copies, LocalMemoryPublish)
    })
}

#[ruststream::app(runtime = embassy)]
fn audit_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.with_codec(PostcardCodec)
            .include(on_asks.batch::<3>())
            .out(Audit, LocalMemoryPublish)
    })
}

#[test]
fn a_batch_handler_publishes_through_its_slot_once_per_publish_without_allocation()
-> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(audit_app(Bus::new(&BUS))).await?;
        publish_gated(&tb, &[GATE][..], [&[1], &[2], &[3]], async |ask| {
            tb.broker::<Bus>()
                .message(&Sent(ask))
                .to("asks")
                .publish()
                .await?;
            Ok(())
        })
        .await?;

        let entries = tb.out::<Audit>().assert_called(4);
        assert_eq!(
            entries
                .messages()
                .iter()
                .map(|entry| entry.payload().to_vec())
                .collect::<Vec<_>>(),
            [vec![GATE], vec![1], vec![2], vec![3]],
            "the gate's entry first, then the batch's, one per ask",
        );
        let bus = tb.broker::<Bus>();
        let outcomes = bus
            .subscriber("asks")
            .assert_batch_sizes(&[1, 3])
            .outcomes();
        assert!(
            outcomes.iter().all(|outcome| *outcome == Outcome::Ack),
            "every ask is acknowledged: {outcomes:?}",
        );
        tb.shutdown().await?;
        Ok(())
    })
}

/// This test's bus for the handler generic over its books.
static BOOKED_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_generic_batch_handler_writes_through_two_slots_without_allocation()
-> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(booked_app(Bus::new(&BOOKED_BUS))).await?;
        publish_gated(&tb, &[GATE][..], [&[1], &[2], &[3]], async |ask| {
            tb.broker::<Bus>()
                .message(&Sent(ask))
                .to("asks")
                .publish()
                .await?;
            Ok(())
        })
        .await?;

        for entries in [
            tb.out::<Books>().assert_called(4),
            tb.out::<Copies>().assert_called(4),
        ] {
            assert_eq!(
                entries
                    .messages()
                    .iter()
                    .map(|entry| entry.payload().to_vec())
                    .collect::<Vec<_>>(),
                [vec![100 + GATE], vec![101], vec![102], vec![103]],
                "the gate's entry first, then one per ask",
            );
        }
        tb.shutdown().await?;
        Ok(())
    })
}
