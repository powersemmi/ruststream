//! A panic in a batch handler is settled by the subscriber's panic policy, for the whole batch.

use crate::common;
use crate::log_capture::Captured;

use std::convert::Infallible;
use std::iter;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::Order;
use ruststream::memory::prelude::*;
use ruststream::testing::{Outcome, TestApp};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

const RETRY_DELAY: Duration = Duration::from_secs(30);

/// Whether the handler has panicked already.
#[derive(Default)]
pub(super) struct Tripped(AtomicBool);

impl Tripped {
    /// Whether this is the first time it is asked.
    pub(super) fn first(&self) -> bool {
        !self.0.swap(true, Ordering::SeqCst)
    }
}

pub(super) fn panic_once(ctx: &Context<'_, (), Tripped>) {
    assert!(ctx.state().0.swap(true, Ordering::SeqCst), "first call");
}

#[subscriber("dropped", on_failure(panic = drop))]
async fn dropped(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber("skipped", on_failure(panic = skip))]
async fn skipped(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber("retried", on_failure(panic = retry))]
async fn retried(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber("delayed", on_failure(panic = retry_after(RETRY_DELAY)))]
async fn delayed(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber("poisoned", on_failure(panic = retry))]
async fn poisoned(orders: &[Order]) -> HandlerOutcome {
    assert!(orders.is_empty(), "every batch panics");
    HandlerOutcome::ack()
}

/// A broker whose log already holds three orders, so the opening replay is one batch of three.
pub(super) async fn three_orders(name: &str) -> MemoryBroker<Retaining> {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(32)));
    let publisher = broker.publisher();
    for id in [1u32, 2, 3] {
        publisher
            .message(&Order { id })
            .to(name)
            .publish()
            .await
            .expect("publish");
    }
    broker
}

pub(super) fn ids(batches: &[Vec<Order>]) -> Vec<Vec<u32>> {
    batches
        .iter()
        .map(|batch| batch.iter().map(|order| order.id).collect())
        .collect()
}

macro_rules! start {
    ($handler:ident, $name:literal) => {{
        let app = RustStream::new(AppInfo::new($name, "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(Tripped::default()))
            .with_broker(three_orders($name).await, |b| {
                b.include(
                    $handler
                        .batch(nonzero!(8))
                        .start_at(MemoryPosition::start()),
                )
            });
        TestApp::start(app).await.expect("startup failed")
    }};
}

#[tokio::test]
async fn a_dropped_batch_does_not_come_back() {
    let tb = start!(dropped, "dropped");
    tb.settle().await.expect("the batch settles");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker
        .subscriber("dropped")
        .assert_called_once()
        .panicked()
        .settled(HandlerOutcome::drop());
    tb.assert_running();
}

#[tokio::test]
async fn a_skipped_batch_is_acked() {
    let tb = start!(skipped, "skipped");
    tb.settle().await.expect("the batch settles");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker
        .subscriber("skipped")
        .assert_called_once()
        .panicked()
        .settled(HandlerOutcome::ack());
    tb.assert_running();
}

#[tokio::test]
async fn a_retried_batch_comes_back_whole() {
    let tb = start!(retried, "retried");
    let broker = tb.broker::<MemoryBroker<Retaining>>();
    // A later call replaces what `settled` reads, so each call is checked as it completes.
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    broker.subscriber("retried").on_call(async move |batch| {
        if seen.fetch_add(1, Ordering::SeqCst) == 0 {
            batch.panicked().settled(HandlerOutcome::retry());
        } else {
            batch.settled(HandlerOutcome::ack());
        }
    });
    // A check that fails inside the hook stops the dispatch, so the wait has a guard of its own.
    timeout(Duration::from_secs(5), tb.settle())
        .await
        .expect("each call settles as expected")
        .expect("settle");

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let subscriber = broker.subscriber("retried");
    assert_eq!(ids(&subscriber.batches()), [[1, 2, 3], [1, 2, 3]]);
}

#[tokio::test(start_paused = true)]
async fn a_delayed_batch_comes_back_after_its_delay() {
    let tb = start!(delayed, "delayed");
    tb.settle().await.expect("the batch settles");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker
        .subscriber("delayed")
        .assert_called_once()
        .panicked()
        .settled(HandlerOutcome::retry_after(RETRY_DELAY));

    tb.advance(RETRY_DELAY).await.expect("advance");

    let subscriber = broker.subscriber("delayed");
    assert_eq!(ids(&subscriber.batches()), [[1, 2, 3], [1, 2, 3]]);
    subscriber.settled(HandlerOutcome::ack());
}

#[tokio::test]
async fn the_attempts_cap_sends_a_panicking_batch_to_the_dead_letter() {
    let app = RustStream::new(AppInfo::new("poisoned", "0.1.0")).with_broker(
        three_orders("poisoned").await,
        |b| {
            b.include(
                poisoned
                    .batch(nonzero!(8))
                    .start_at(MemoryPosition::start()),
            )
            .max_attempts(nonzero!(2u32))
            .dead_letter("dead")
        },
    );
    let tb = TestApp::start(app).await.expect("startup failed");
    tb.settle().await.expect("both attempts settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    broker.subscriber("poisoned").assert_called(2).panicked();
    broker.published::<Order>("dead").assert_called(3);
    tb.assert_running();
}

#[tokio::test]
async fn the_batch_after_a_panicked_one_is_served() {
    let tb = start!(dropped, "dropped");
    tb.settle().await.expect("the batch settles");

    tb.message(&Order { id: 4 })
        .to("dropped")
        .publish()
        .await
        .expect("publish");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("dropped");
    assert_eq!(ids(&subscriber.batches()), [vec![1, 2, 3], vec![4]]);
    assert_eq!(subscriber.outcomes(), [Outcome::Panicked, Outcome::Ack]);
    subscriber.settled(HandlerOutcome::ack());
}

/// Panics on the batch that holds the first order.
#[subscriber("pooled", workers(2), on_failure(panic = drop))]
async fn pooled(orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    if orders[0].id == 1 {
        panic_once(ctx);
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_serves_the_batches_beside_and_after_a_panicked_one() {
    let app = RustStream::new(AppInfo::new("pooled", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Tripped::default()))
        .with_broker(three_orders("pooled").await, |b| {
            b.include(pooled.batch(nonzero!(1)).start_at(MemoryPosition::start()))
        });
    let tb = TestApp::start(app).await.expect("startup failed");
    tb.settle().await.expect("every batch settles");
    for id in [4u32, 5] {
        tb.message(&Order { id })
            .to("pooled")
            .publish()
            .await
            .expect("publish");
    }

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("pooled");
    let mut served = ids(&subscriber.batches());
    served.sort();
    assert_eq!(served, [[1], [2], [3], [4], [5]]);
    let panicked = subscriber
        .outcomes()
        .into_iter()
        .filter(|outcome| *outcome == Outcome::Panicked)
        .count();
    assert_eq!(panicked, 1);
    tb.assert_running();
}

/// Answers one element short on its first call, which the batch contract refuses by panicking.
#[subscriber("short", on_failure(panic = retry))]
async fn short_outcomes(
    orders: &[Order],
    ctx: &mut Context<'_, (), Tripped>,
) -> Vec<HandlerOutcome> {
    let answered = orders.len() - usize::from(ctx.state().first());
    iter::repeat_with(HandlerOutcome::ack)
        .take(answered)
        .collect()
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema, Outgoing)]
struct Receipt {
    id: u32,
}

#[subscriber("short", reply("short.out"), on_failure(panic = retry))]
async fn short_replies(orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> Vec<Receipt> {
    let answered = orders.len() - usize::from(ctx.state().first());
    orders
        .iter()
        .take(answered)
        .map(|order| Receipt { id: order.id })
        .collect()
}

#[tokio::test]
async fn a_batch_with_an_outcome_too_few_panics_and_comes_back_whole() {
    let tb = start!(short_outcomes, "short");
    tb.settle().await.expect("both calls settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("short");
    assert_eq!(subscriber.outcomes(), [Outcome::Panicked, Outcome::Ack]);
    assert_eq!(ids(&subscriber.batches()), [[1, 2, 3], [1, 2, 3]]);
}

#[tokio::test]
async fn a_batch_with_a_reply_too_few_panics_and_comes_back_whole() {
    let tb = start!(short_replies, "short");
    tb.settle().await.expect("both calls settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let subscriber = broker.subscriber("short");
    assert_eq!(subscriber.outcomes(), [Outcome::Panicked, Outcome::Ack]);
    assert_eq!(ids(&subscriber.batches()), [[1, 2, 3], [1, 2, 3]]);
    // The panicked call published nothing: the replies are the second call's alone.
    broker.published::<Receipt>("short.out").assert_called(3);
}

/// Whether the handler has panicked already, and how often its hook ran.
#[derive(Default)]
struct Hooked {
    tripped: Tripped,
    runs: Arc<AtomicUsize>,
}

fn hook_then_panic_once(ctx: &mut Context<'_, (), Hooked>) {
    let runs = Arc::clone(&ctx.state().runs);
    ctx.after_settle(async move {
        runs.fetch_add(1, Ordering::SeqCst);
    });
    assert!(!ctx.state().tripped.first(), "first call");
}

#[subscriber("hooked", on_failure(panic = drop))]
async fn hooked_drop(_orders: &[Order], ctx: &mut Context<'_, (), Hooked>) -> HandlerOutcome {
    hook_then_panic_once(ctx);
    HandlerOutcome::ack()
}

#[subscriber("hooked", on_failure(panic = fail_fast))]
async fn hooked_fail_fast(_orders: &[Order], ctx: &mut Context<'_, (), Hooked>) -> HandlerOutcome {
    hook_then_panic_once(ctx);
    HandlerOutcome::ack()
}

macro_rules! hooked {
    ($handler:ident, $runs:ident) => {{
        let state = Hooked {
            runs: Arc::clone(&$runs),
            ..Hooked::default()
        };
        let app = RustStream::new(AppInfo::new("hooked", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(state))
            .with_broker(three_orders("hooked").await, |b| {
                b.include(
                    $handler
                        .batch(nonzero!(8))
                        .start_at(MemoryPosition::start()),
                )
            });
        TestApp::start(app).await.expect("startup failed")
    }};
}

#[tokio::test]
async fn a_hook_of_a_panicked_batch_runs_once_the_policy_has_settled_it() {
    let runs = Arc::new(AtomicUsize::new(0));
    let tb = hooked!(hooked_drop, runs);
    tb.settle().await.expect("the batch settles");
    tb.drain().await;

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_hook_of_a_batch_that_failed_fast_does_not_run() {
    let runs = Arc::new(AtomicUsize::new(0));
    let tb = hooked!(hooked_fail_fast, runs);
    let _ = tb.settle().await;
    tb.assert_shut_down();
    // The shutdown waits for every hook that was spawned.
    let result = tb.shutdown().await;

    assert!(result.is_err(), "{result:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[subscriber("logged", on_failure(panic = drop))]
async fn logged(_orders: &[Order], ctx: &mut Context<'_, (), Tripped>) -> HandlerOutcome {
    panic_once(ctx);
    HandlerOutcome::ack()
}

#[tokio::test]
async fn the_log_names_the_subscription_the_count_and_the_policy() {
    let captured = Captured::default();
    let _installed = captured.install();
    let tb = start!(logged, "logged");
    tb.settle().await.expect("the batch settles");

    let lines = captured.lines_with("batch handler panicked");
    assert_eq!(lines.len(), 1, "{}", captured.text());
    for field in ["subscription=logged", "messages=3", "policy=\"drop\""] {
        assert!(lines[0].contains(field), "{field}: {}", lines[0]);
    }
}
