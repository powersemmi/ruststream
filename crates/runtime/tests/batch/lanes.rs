//! Batch handlers whose elements skip the codec take `Out` slots and batch replies: a batch of
//! [`Deserialized`] payloads and a batch of values the subscription's batches lend, each with a
//! slot, a reply per element, and both.

use crate::carrying;
use crate::common;

use std::error;

use carrying::{Row, Rows};
use common::Wire;
use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

/// A payload as its bytes, borrowed from the delivery.
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

/// The entry a handler writes through its slot for one element.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "audit")]
struct Entry {
    len: usize,
}

#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// The reply a handler answers one element with.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "echoes")]
struct Echo {
    len: usize,
}

/// A retaining bus that already holds `payloads` on `subject`: a batch subscription opened at the
/// start of its log takes all of them in its first batch.
async fn holding(
    subject: &str,
    payloads: &[&str],
) -> Result<MemoryBroker<Retaining>, Box<dyn error::Error>> {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(32)));
    let publisher = broker.publisher();
    for payload in payloads {
        publisher
            .message(&Wire::of(payload))
            .to(subject)
            .publish()
            .await?;
    }
    Ok(broker)
}

/// Publishes one entry per frame through the slot.
#[subscriber("frames")]
async fn audit_frames(
    frames: &[Frame<'_>],
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    for frame in frames {
        if audit
            .message(&Entry { len: frame.0.len() })
            .publish()
            .await
            .is_err()
        {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_deserialized_frames_publishes_through_a_slot()
-> Result<(), Box<dyn error::Error>> {
    let broker = holding("frames", &["a", "bb", "ccc"]).await?;
    let app = RustStream::new(AppInfo::new("frames", "0.0.0")).with_broker(broker, |b| {
        b.include(
            audit_frames
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
        .out(Audit, Publish)
    });
    let tb = TestApp::start(app).await?;
    tb.settle().await?;

    assert_eq!(
        tb.out::<Audit>()
            .assert_called(3)
            .decoded_as::<Entry>()
            .decoded(),
        [Entry { len: 1 }, Entry { len: 2 }, Entry { len: 3 }],
    );
    tb.broker::<MemoryBroker<Retaining>>()
        .subscriber("frames")
        .assert_batch_sizes(&[3])
        .settled(HandlerOutcome::ack());
    Ok(())
}

/// Publishes one entry per row through the slot.
#[subscriber(Rows::new("rows"))]
async fn audit_rows(rows: &[Row], Out(audit): Out<impl Publisher, Audit>) -> HandlerOutcome {
    for row in rows {
        if audit
            .message(&Entry {
                len: row.name.len(),
            })
            .publish()
            .await
            .is_err()
        {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_carried_rows_publishes_through_a_slot() -> Result<(), Box<dyn error::Error>> {
    let broker = holding("rows", &["1:al", "2:bea", "3:carl"]).await?;
    let app = RustStream::new(AppInfo::new("rows", "0.0.0")).with_broker(broker, |b| {
        b.include(
            audit_rows
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
        .out(Audit, Publish)
    });
    let tb = TestApp::start(app).await?;
    tb.settle().await?;

    assert_eq!(
        tb.out::<Audit>()
            .assert_called(3)
            .decoded_as::<Entry>()
            .decoded(),
        [Entry { len: 2 }, Entry { len: 3 }, Entry { len: 4 }],
    );
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    assert_eq!(
        broker.subscriber("rows").received_values::<Row>(),
        [Row::new(1, "al"), Row::new(2, "bea"), Row::new(3, "carl")],
    );
    broker
        .subscriber("rows")
        .assert_batch_sizes(&[3])
        .settled(HandlerOutcome::ack());
    Ok(())
}

/// Answers every frame with its length.
#[subscriber("frames", reply)]
async fn echo_frames(frames: &[Frame<'_>]) -> Vec<Echo> {
    frames
        .iter()
        .map(|frame| Echo { len: frame.0.len() })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_deserialized_frames_replies_per_element() -> Result<(), Box<dyn error::Error>> {
    let broker = holding("frames", &["a", "bb"]).await?;
    let app = RustStream::new(AppInfo::new("frames", "0.0.0")).with_broker(broker, |b| {
        b.include(
            echo_frames
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
    });
    let tb = TestApp::start(app).await?;
    tb.settle().await?;

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    assert_eq!(
        broker
            .published::<Echo>("echoes")
            .assert_called(2)
            .decoded(),
        [Echo { len: 1 }, Echo { len: 2 }],
    );
    broker
        .subscriber("frames")
        .assert_batch_sizes(&[2])
        .settled(HandlerOutcome::ack());
    Ok(())
}

/// Answers every row with the length of its name.
#[subscriber(Rows::new("rows"), reply)]
async fn echo_rows(rows: &[Row]) -> Vec<Echo> {
    rows.iter()
        .map(|row| Echo {
            len: row.name.len(),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_carried_rows_replies_per_element() -> Result<(), Box<dyn error::Error>> {
    let broker = holding("rows", &["1:al", "2:bea"]).await?;
    let app = RustStream::new(AppInfo::new("rows", "0.0.0")).with_broker(broker, |b| {
        b.include(
            echo_rows
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
    });
    let tb = TestApp::start(app).await?;
    tb.settle().await?;

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    assert_eq!(
        broker
            .published::<Echo>("echoes")
            .assert_called(2)
            .decoded(),
        [Echo { len: 2 }, Echo { len: 3 }],
    );
    broker
        .subscriber("rows")
        .assert_batch_sizes(&[2])
        .settled(HandlerOutcome::ack());
    Ok(())
}

/// Answers every frame and writes an entry for it through the slot.
#[subscriber("frames", reply)]
async fn echo_and_audit_frames(
    frames: &[Frame<'_>],
    Out(audit): Out<impl Publisher, Audit>,
) -> Result<Vec<Echo>, HandlerOutcome> {
    for frame in frames {
        if audit
            .message(&Entry { len: frame.0.len() })
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
    }
    Ok(frames
        .iter()
        .map(|frame| Echo { len: frame.0.len() })
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_deserialized_frames_replies_and_publishes_through_a_slot()
-> Result<(), Box<dyn error::Error>> {
    let broker = holding("frames", &["a", "bb"]).await?;
    let app = RustStream::new(AppInfo::new("frames", "0.0.0")).with_broker(broker, |b| {
        b.include(
            echo_and_audit_frames
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
        .out(Audit, Publish)
    });
    let tb = TestApp::start(app).await?;
    tb.settle().await?;

    assert_eq!(
        tb.out::<Audit>()
            .assert_called(2)
            .decoded_as::<Entry>()
            .decoded(),
        [Entry { len: 1 }, Entry { len: 2 }],
    );
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    assert_eq!(
        broker
            .published::<Echo>("echoes")
            .assert_called(2)
            .decoded(),
        [Echo { len: 1 }, Echo { len: 2 }],
    );
    broker
        .subscriber("frames")
        .assert_batch_sizes(&[2])
        .settled(HandlerOutcome::ack());
    Ok(())
}

/// Answers every row and writes an entry for it through the slot.
#[subscriber(Rows::new("rows"), reply)]
async fn echo_and_audit_rows(
    rows: &[Row],
    Out(audit): Out<impl Publisher, Audit>,
) -> Result<Vec<Echo>, HandlerOutcome> {
    for row in rows {
        if audit
            .message(&Entry {
                len: row.name.len(),
            })
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
    }
    Ok(rows
        .iter()
        .map(|row| Echo {
            len: row.name.len(),
        })
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_of_carried_rows_replies_and_publishes_through_a_slot()
-> Result<(), Box<dyn error::Error>> {
    let broker = holding("rows", &["1:al", "2:bea"]).await?;
    let app = RustStream::new(AppInfo::new("rows", "0.0.0")).with_broker(broker, |b| {
        b.include(
            echo_and_audit_rows
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
        .out(Audit, Publish)
    });
    let tb = TestApp::start(app).await?;
    tb.settle().await?;

    assert_eq!(
        tb.out::<Audit>()
            .assert_called(2)
            .decoded_as::<Entry>()
            .decoded(),
        [Entry { len: 2 }, Entry { len: 3 }],
    );
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    assert_eq!(
        broker
            .published::<Echo>("echoes")
            .assert_called(2)
            .decoded(),
        [Echo { len: 2 }, Echo { len: 3 }],
    );
    broker
        .subscriber("rows")
        .assert_batch_sizes(&[2])
        .settled(HandlerOutcome::ack());
    Ok(())
}
