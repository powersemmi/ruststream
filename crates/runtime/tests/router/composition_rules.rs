//! Integration tests pinning the composition rules documented in the Subscribers guide: the
//! feature pairs (transactional x workers, Buffered x workers, publishing x workers) whose
//! interaction is promised in prose. The remaining pairs are pinned elsewhere: workers x batch
//! and retry x pools / keyed workers in `workers.rs` and `retry_semantics.rs`.
//!
//! Each suite injects its deliveries together: a pool and a size-capped buffer only compose with
//! anything while several deliveries are in flight, and the harness settles the whole reaction
//! before the injections resolve.

use crate::common;
use crate::one_at_a_time::OneAtATime;

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use common::{Order, Receipt};
use futures::future::join_all;
use ruststream::Buffered;
use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use tokio::sync::Barrier;
use tokio::time;

/// A pool that ran its batches one at a time parks on the barrier forever; the deadline turns
/// that into a failed assertion.
const OVERLAP_DEADLINE: Duration = Duration::from_secs(5);

/// Passes the barrier only with two batches in flight at once; the replies of each batch go out
/// in a transaction.
#[subscriber("tx-in", reply("tx-out"), workers(2))]
async fn tx_confirm(orders: &[Order], ctx: &mut Context<'_, (), Arc<Barrier>>) -> Vec<Receipt> {
    ctx.state().wait().await;
    orders.iter().map(|o| Receipt { id: o.id }).collect()
}

/// The ids of every order the injections below carry.
fn orders(count: u32) -> Vec<Order> {
    (1..=count).map(|id| Order { id }).collect()
}

/// Sorted ids, so an assertion can name what arrived without naming the order a pool chose.
fn sorted_ids(receipts: &[Receipt]) -> Vec<u32> {
    let mut ids: Vec<u32> = receipts.iter().map(|r| r.id).collect();
    ids.sort_unstable();
    ids
}

/// Transactional reply publishing composes with a batch pool: batches are in flight
/// concurrently, and every delivered order's reply is committed exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transactional_replies_compose_with_a_batch_pool() {
    let app = RustStream::new(AppInfo::new("tx", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Arc::new(Barrier::new(2))))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(tx_confirm.batch(nonzero!(1)))
                .out(Reply, TransactionalPublish)
                .transactional()
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    // Four orders, each published once; expect one committed receipt per handled order.
    let input = orders(4);
    let published = time::timeout(
        OVERLAP_DEADLINE,
        join_all(
            input
                .iter()
                .map(|order| tb.message(order).to("tx-in").publish()),
        ),
    )
    .await
    .expect("two batches are in flight at once");
    for result in published {
        result.expect("publish");
    }

    let receipts: Vec<Receipt> = tb
        .broker::<MemoryBroker>()
        .published::<Receipt>("tx-out")
        .decoded();
    assert_eq!(
        sorted_ids(&receipts),
        [1, 2, 3, 4],
        "every handled order must be confirmed exactly once",
    );
}

/// Client-side batching under a pool: the batch size or the adapter's deadline (not the pool)
/// closes a batch. The adapter is broker-author machinery, spelled here by hand to pin the
/// composition; the size stays the mount site's.
#[subscriber(Buffered::<OneAtATime<Name>>::new(OneAtATime(Name::new("buf-in")))
    .max_wait(Duration::from_millis(10)), workers(2))]
async fn buffered_drain(orders: &[Order]) -> HandlerOutcome {
    let _ = orders;
    HandlerOutcome::ack()
}

/// The Buffered adapter composes with a batch pool: batches still close by size or deadline,
/// the pool only bounds how many are processed at once. Every delivery is drained.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn buffered_sources_compose_with_a_batch_pool() {
    let app = RustStream::new(AppInfo::new("buf", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(buffered_drain.batch(nonzero!(2)))
    });
    let tb = TestApp::start(app).await.expect("startup failed");

    // Six deliveries against a size cap of two: they cannot all fit in one batch.
    let input = orders(6);
    for result in join_all(
        input
            .iter()
            .map(|order| tb.message(order).to("buf-in").publish()),
    )
    .await
    {
        result.expect("publish");
    }

    let batches: Vec<Vec<Order>> = tb.broker::<MemoryBroker>().subscriber("buf-in").batches();
    let mut drained: Vec<u32> = batches.iter().flatten().map(|o| o.id).collect();
    // The pool runs batches concurrently, so which batch lands first is its business; that every
    // delivery ends up in one is not.
    drained.sort_unstable();
    assert_eq!(
        drained,
        [1, 2, 3, 4, 5, 6],
        "every delivery must be drained"
    );
    assert!(
        batches.iter().all(|batch| batch.len() <= 2),
        "the size cap must close a batch before the pool does: {:?}",
        batches.iter().map(Vec::len).collect::<Vec<_>>(),
    );
}

/// Reply publishing under a pool: replies are produced concurrently.
#[subscriber("pub-in", reply("pub-out"), workers(3))]
async fn pooled_relay(o: &Order) -> Receipt {
    Receipt { id: o.id }
}

/// A publishing handler composes with a worker pool: every delivery's reply arrives; reply
/// order across deliveries is not promised (the pool processes them concurrently).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publishing_replies_compose_with_a_worker_pool() {
    let app = RustStream::new(AppInfo::new("pub", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(pooled_relay));
    let tb = TestApp::start(app).await.expect("startup failed");

    let input = orders(4);
    for result in join_all(
        input
            .iter()
            .map(|order| tb.message(order).to("pub-in").publish()),
    )
    .await
    {
        result.expect("publish");
    }

    let replied: Vec<Receipt> = tb
        .broker::<MemoryBroker>()
        .published::<Receipt>("pub-out")
        .decoded();
    assert_eq!(
        sorted_ids(&replied),
        [1, 2, 3, 4],
        "every delivery's reply must arrive",
    );
}
