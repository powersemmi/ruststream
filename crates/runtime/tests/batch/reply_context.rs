//! A batch that answers and reads the broker's subscription-scoped context in one body.
//!
//! The reply axis and the context axis are independent: naming the broker's batch context
//! (`MemoryBatchContext` here) must leave the `reply(..)` clause intact, and the reposition
//! handle the context carries must be live while the replies are produced.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use ruststream::Seeker;
use ruststream::memory::{
    MemoryBatchContext, MemoryBroker, MemoryPosition, Retaining, Retention, SeekHandle,
};
use ruststream::prelude::*;
use ruststream::testing::TestApp;

#[derive(Debug, Serialize, Deserialize, JsonSchema, Outgoing)]
#[outgoing(headers = Cursor)]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Outgoing)]
struct Digest {
    id: u64,
}

/// The producer's cursor contract: an element carrying `resume_at` asks the consumer to
/// reposition the subscription to that log position once the batch is settled.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct Cursor {
    resume_at: Option<u64>,
}

/// Answers every order with a digest, repositioning the subscription through the batch context
/// before it answers: where to resume rides the elements' own header contract, since a batch
/// context carries no per-delivery data.
#[subscriber("replay.orders", reply("replay.digests"))]
async fn replay_digest(
    batch: &[Message<Cursor, Order>],
    ctx: &mut Context<'_, MemoryBatchContext>,
) -> Result<Vec<Digest>, HandlerOutcome> {
    let target = batch
        .iter()
        .find_map(|element| element.headers.resume_at)
        .map(|sequence| usize::try_from(sequence).expect("test positions are small"));
    if let Some(sequence) = target
        && ctx
            .context(SeekHandle)
            .seek(MemoryPosition::sequence(sequence))
            .await
            .is_err()
    {
        return Err(HandlerOutcome::retry());
    }
    Ok(batch
        .iter()
        .map(|element| Digest {
            id: element.body.id,
        })
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replying_batch_repositions_through_the_batch_context() {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(32)));
    let publisher = broker.publisher();
    // The orders sit at log positions 0, 1 and 2 before the subscription opens, so the replay
    // hands the body all three. The first one asks to resume at position 2.
    for (id, resume_at) in [(1, Some(2)), (2, None), (3, None)] {
        publisher
            .message(&Order { id })
            .with_headers(&Cursor { resume_at })
            .to("replay.orders")
            .publish()
            .await
            .expect("publish");
    }
    let app = RustStream::new(AppInfo::new("replay", "0.1.0")).with_broker(broker, |b| {
        b.include(
            replay_digest
                .batch(nonzero!(8))
                .start_at(MemoryPosition::start()),
        )
    });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.settle().await.expect("the replay settles");

    // The third order is read again after the seek, so it is answered twice. A failed reposition
    // would settle the batch as a retry.
    tb.broker::<MemoryBroker<Retaining>>()
        .subscriber("replay.orders")
        .assert_batch_sizes(&[3, 1])
        .settled(HandlerOutcome::ack());
    let digests = tb
        .broker::<MemoryBroker<Retaining>>()
        .published::<Digest>("replay.digests");
    let ids: Vec<u64> = digests.decoded().iter().map(|reply| reply.id).collect();
    assert_eq!(
        ids,
        [1, 2, 3, 3],
        "the subscription must resume at the named position",
    );

    tb.shutdown().await.expect("graceful shutdown");
}
