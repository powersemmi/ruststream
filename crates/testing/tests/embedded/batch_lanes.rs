//! A batch of `Deserialized` payloads on the embedded runner takes an `Out` slot and answers every
//! element, and a reply the bus refuses reaches the handler's `.error` continuation once the batch
//! is settled. Driven through `TestApp` on embassy-time's mock clock.
//!
//! The harness lets the app handle each publish before it returns, so a batch of several frames is
//! made the way a busy bus makes it: the first frame holds the handler for a second of the mock
//! clock and the rest queue behind it.

// The apps and their handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::iter::once;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use embassy_futures::block_on;
use embassy_time::{Duration as EmbassyDuration, Timer};
use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
use ruststream::nonzero;
use ruststream::runtime::{EmbeddedApp, Failures, HandlerOutcome, Mounts, Out, SubscriberSettings};
use ruststream::testing::Outcome;
use ruststream::testing::embedded::TestApp;
use ruststream::{Deserialized, OutSlot, Outgoing, Publisher, Serialized, subscriber};
use serde::{Deserialize, Serialize};

/// The board's bus: each subscription holds four messages, waiting or in hand.
type Bus = LocalMemoryBroker<4>;

/// A frame as its bytes, borrowed from the delivery; its first byte is its id.
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

impl Frame<'_> {
    fn id(&self) -> u8 {
        self.0.first().copied().unwrap_or(GATE)
    }
}

/// A frame the test publishes, as its bytes.
#[derive(Outgoing, Serialized)]
struct Sent(Vec<u8>);

/// The entry the handler writes to the audit log for each frame: the frame's id as its own bytes.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "audit-log")]
struct Entry([u8; 1]);

/// The slot audit entries leave through.
#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// The answer to one frame.
#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
#[outgoing(name = "answers")]
struct Verdict {
    id: u8,
}

/// The id of the frame that holds the handler.
const GATE: u8 = 0;

/// Holds the handler for a second of the mock clock on the gate, so the frames behind it make
/// one batch.
async fn hold_on_gate(frames: &[Frame<'_>]) {
    if frames.iter().any(|frame| frame.id() == GATE) {
        Timer::after(EmbassyDuration::from_secs(1)).await;
    }
}

/// Writes one entry per frame through the slot.
#[subscriber(LocalMemorySource::new("frames"))]
async fn on_frames(frames: &[Frame<'_>], Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    hold_on_gate(frames).await;
    for frame in frames {
        if audit.message(&Entry([frame.id()])).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

/// Answers every frame with its id.
#[subscriber(LocalMemorySource::new("frames"), reply)]
async fn on_asked(frames: &[Frame<'_>]) -> Vec<Verdict> {
    hold_on_gate(frames).await;
    frames
        .iter()
        .map(|frame| Verdict { id: frame.id() })
        .collect()
}

/// A reply the `.error` continuation was told about: its destination and its bytes.
type LostReply = (String, Vec<u8>);

/// What the `.error` continuation was told.
#[derive(Clone, Default)]
struct Lost(Arc<Mutex<Vec<LostReply>>>);

impl Lost {
    fn told(&self) -> Vec<LostReply> {
        self.0.lock().expect("the handlers never panic").clone()
    }
}

/// Answers every frame with its id, and records the replies it loses.
#[subscriber(LocalMemorySource::new("frames"), reply)]
async fn on_lossy(frames: &[Frame<'_>], ctx: &mut Context<'_, (), Lost>) -> Vec<Verdict> {
    hold_on_gate(frames).await;
    let lost = ctx.state().clone();
    ctx.after(HandlerOutcome::ack())
        .error(async move |failures: Failures| {
            for failed in failures {
                let (_error, message) = failed.into_parts();
                lost.0.lock().expect("the handlers never panic").push((
                    message.destination().to_owned(),
                    message.payload().expect("the bytes").to_vec(),
                ));
            }
        });
    frames
        .iter()
        .map(|frame| Verdict { id: frame.id() })
        .collect()
}

/// Takes the answers.
#[subscriber(LocalMemorySource::new("answers"))]
async fn on_answers(answer: &Verdict) -> HandlerOutcome {
    let _ = answer.id;
    HandlerOutcome::ack()
}

/// Holds its answer for an hour of the mock clock, so the answers subscription stays full.
#[subscriber(LocalMemorySource::new("answers"))]
async fn on_answers_stuck(answer: &Verdict) -> HandlerOutcome {
    let _ = answer.id;
    Timer::after(EmbassyDuration::from_secs(3600)).await;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn audit_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_frames.batch(nonzero!(3)))
            .out(Audit, LocalMemoryPublish)
    })
}

#[ruststream::app(runtime = embassy)]
fn reply_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_answers)
            .include(on_asked.batch(nonzero!(3)))
            .out_reply(LocalMemoryPublish)
    })
}

#[ruststream::app(runtime = embassy)]
fn lossy_app(bus: Bus) -> EmbeddedApp<impl Mounts<State = Lost>> {
    EmbeddedApp::new()
        .with_state(Lost::default())
        .with_broker(bus, |b| {
            b.include(on_answers_stuck)
                .include(on_lossy.batch(nonzero!(3)))
                .out_reply(LocalMemoryPublish)
        })
}

/// Publishes the gate to "frames", then `ids` behind it, and lets the gate open: the frames
/// behind it arrive as one batch.
async fn publish_batch(tb: &TestApp, ids: [u8; 3]) -> Result<(), Box<dyn Error>> {
    for id in once(GATE).chain(ids) {
        tb.broker::<Bus>()
            .message(&Sent(vec![id]))
            .to("frames")
            .publish()
            .await?;
    }
    tb.advance(Duration::from_secs(1)).await?;
    Ok(())
}

#[test]
fn a_batch_of_frames_publishes_through_its_slot_once_per_frame() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(audit_app(Bus::new())).await?;
        publish_batch(&tb, [1, 2, 3]).await?;

        let entries = tb.out::<Audit>().assert_called(4);
        assert_eq!(
            entries
                .messages()
                .iter()
                .map(|entry| entry.payload().to_vec())
                .collect::<Vec<_>>(),
            [vec![GATE], vec![1], vec![2], vec![3]],
            "the gate's entry first, then the batch's, one per frame",
        );
        let bus = tb.broker::<Bus>();
        let outcomes = bus
            .subscriber("frames")
            .assert_batch_sizes(&[1, 3])
            .outcomes();
        assert!(
            outcomes.iter().all(|outcome| *outcome == Outcome::Ack),
            "every frame is acknowledged: {outcomes:?}",
        );
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_batch_of_frames_answers_every_frame_once_in_the_order_of_the_batch()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(reply_app(Bus::new())).await?;
        publish_batch(&tb, [1, 2, 3]).await?;

        let bus = tb.broker::<Bus>();
        assert_eq!(
            bus.subscriber("answers").received::<Verdict>(),
            [
                Verdict { id: GATE },
                Verdict { id: 1 },
                Verdict { id: 2 },
                Verdict { id: 3 },
            ],
            "the gate answers first, then the batch, frame by frame",
        );
        bus.subscriber("frames").assert_batch_sizes(&[1, 3]);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn replies_to_frames_the_bus_refuses_reach_the_error_continuation_and_the_batch_is_acknowledged()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let lost = Lost::default();
        let shared = lost.clone();
        let tb = TestApp::with_state(lossy_app(Bus::new()), move |_| shared).await?;
        // The stuck consumer holds the first of these, so the answers subscription has room for
        // two of the next four replies: the gate's and the batch's first.
        for id in [7, 8] {
            tb.broker::<Bus>()
                .message(&Verdict { id })
                .publish()
                .await?;
        }
        publish_batch(&tb, [1, 2, 3]).await?;

        assert_eq!(
            lost.told(),
            [
                ("answers".to_owned(), br#"{"id":2}"#.to_vec()),
                ("answers".to_owned(), br#"{"id":3}"#.to_vec()),
            ],
            "the reply at index 1 and the one behind it, in the order of the batch",
        );
        let outcomes = tb
            .broker::<Bus>()
            .subscriber("frames")
            .assert_batch_sizes(&[1, 3])
            .outcomes();
        assert!(
            outcomes.iter().all(|outcome| *outcome == Outcome::Ack),
            "the batch is acknowledged though its replies were lost: {outcomes:?}",
        );
        tb.shutdown().await?;
        Ok(())
    })
}
