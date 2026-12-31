//! How a replying batch settles when it does not end in published replies: the handler refuses the
//! batch, no element decodes, or the broker refuses a reply.

use std::error::Error;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ruststream::memory::MemoryPublish;
use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

use crate::common::Wire;
use crate::log_capture::Captured;

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Outgoing)]
struct Confirmation {
    id: u64,
}

type Calls = Arc<AtomicUsize>;

/// Refuses its first batch and confirms every later one.
#[subscriber("orders", reply("confirmations"))]
async fn confirm_on_the_second_call(
    orders: &[Order],
    ctx: &mut Context<'_, (), Calls>,
) -> Result<Vec<Confirmation>, HandlerOutcome> {
    if ctx.state().fetch_add(1, Ordering::SeqCst) == 0 {
        return Err(HandlerOutcome::retry());
    }
    Ok(orders
        .iter()
        .map(|order| Confirmation { id: order.id })
        .collect())
}

#[subscriber("orders", reply("confirmations"))]
async fn confirm(orders: &[Order]) -> Vec<Confirmation> {
    orders
        .iter()
        .map(|order| Confirmation { id: order.id })
        .collect()
}

/// A bus that already holds `frames`, so the subscription's first batch carries all of them.
async fn holding(frames: &[&[u8]]) -> MemoryBroker<Retaining> {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(8)));
    let publisher = broker.publisher();
    for frame in frames {
        publisher
            .message(&Wire::of(frame))
            .to("orders")
            .publish()
            .await
            .expect("publish");
    }
    broker
}

#[tokio::test]
async fn a_refused_batch_publishes_no_reply_and_is_redelivered() {
    let broker = holding(&[br#"{"id":1}"#, br#"{"id":2}"#]).await;
    let app = RustStream::new(AppInfo::new("batch-reply", "0.1.0"))
        .on_startup(async move |()| Ok::<_, io::Error>(Calls::default()))
        .with_broker(broker, |b| {
            b.include(
                confirm_on_the_second_call
                    .batch(nonzero!(8))
                    .start_at(MemoryPosition::start()),
            )
        });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.settle().await.expect("settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let ids: Vec<Vec<u64>> = broker
        .subscriber("orders")
        .batches::<Order>()
        .iter()
        .map(|batch| batch.iter().map(|order| order.id).collect())
        .collect();
    assert_eq!(ids, [[1, 2], [1, 2]], "the whole batch comes back");
    // Two replies, not four: the refused call published nothing.
    assert_eq!(
        broker.published::<Confirmation>("confirmations").decoded(),
        [Confirmation { id: 1 }, Confirmation { id: 2 }],
    );
}

#[tokio::test]
async fn a_batch_nothing_of_which_decodes_never_reaches_the_handler() {
    let broker = holding(&[b"not json", b"also not json"]).await;
    let app = RustStream::new(AppInfo::new("batch-reply", "0.1.0")).with_broker(broker, |b| {
        b.include(confirm.batch(nonzero!(8)).start_at(MemoryPosition::start()))
    });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.settle()
        .await
        .expect("dropped elements are not redelivered");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker.subscriber("orders").assert_not_called();
    broker
        .published::<Confirmation>("confirmations")
        .assert_called(0);
}

/// Refuses the confirmation of order 2 and takes every other publish.
#[derive(Clone)]
struct RefusesSecond;

impl PublishLayer for RefusesSecond {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.payload() == br#"{"id":2}"# {
            return Err(io::Error::other("refused").into());
        }
        next.run(out).await
    }
}

/// The handler already did its work for every element, so a redelivery would do it again. With a
/// plain publisher the replies sent before the failure stay visible and the rest are lost, and the
/// log says which subscription, reply channel, reply type and error that was.
#[tokio::test]
async fn a_failed_reply_publish_acks_the_whole_batch_and_logs_it() {
    let broker = holding(&[br#"{"id":1}"#, br#"{"id":2}"#, br#"{"id":3}"#]).await;
    let captured = Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("batch-reply", "0.1.0"))
        .publish_layer(RefusesSecond)
        .with_broker(broker, |b| {
            b.include(confirm.batch(nonzero!(8)).start_at(MemoryPosition::start()))
                .out_reply(MemoryPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");
    tb.settle().await.expect("settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker
        .subscriber("orders")
        .assert_batch_sizes(&[3])
        .settled(HandlerOutcome::ack());
    assert_eq!(
        broker.published::<Confirmation>("confirmations").decoded(),
        [Confirmation { id: 1 }],
    );
    let lines = captured.lines_with("batch reply publish failed and is not repeated; the replies are lost unless the broker took them");
    assert_eq!(lines.len(), 1, "{lines:?}");
    for needle in [
        "subscription=orders",
        "reply=confirmations",
        "Confirmation",
        "error=refused",
    ] {
        assert!(lines[0].contains(needle), "{needle}: {}", lines[0]);
    }
}
