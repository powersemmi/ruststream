//! One batch through its handler, and the panic policy over the batch a panic leaves.

#[cfg(any(feature = "std", feature = "testing"))]
use alloc::format;
#[cfg(not(any(feature = "std", feature = "testing")))]
use core::convert::Infallible;
#[cfg(any(feature = "std", feature = "testing"))]
use core::panic::AssertUnwindSafe;
#[cfg(feature = "testing")]
use core::pin::pin;

#[cfg(any(feature = "std", feature = "testing"))]
use futures::FutureExt;
#[cfg(any(feature = "std", feature = "testing"))]
use ruststream_core::diag::error;
use ruststream_core::{EncodeBuf, Places};

use crate::HeaderSet;
use crate::batch::{BatchHandler, TakenBatch};
use crate::context::Context;
use crate::failure::DispatchFailure;
#[cfg(any(feature = "std", feature = "testing"))]
use crate::failure::{FailurePolicy, panic_reason};
use crate::host::{Halt, SendHost, detach_continuation};
#[cfg(feature = "testing")]
use crate::testing::coordinator::calls_in_harness_scope;
#[cfg(feature = "testing")]
use crate::testing::harness_section;

use super::Delivery;
#[cfg(feature = "testing")]
use super::call::CallOnPoll;
#[cfg(feature = "testing")]
use super::harness_scope;

/// Runs one batch through its handler under panic protection. The handler settles the batch's
/// deliveries; what a panic leaves of them is in `taken`, and the panic policy settles it whole:
/// `fail_fast` leaves it unsettled and tears the service down. Ungated `after_settle` hooks run
/// once the batch has settled (per-element outcomes make a gated hook ill-defined on a batch).
// The loop hands this everything one batch needs, the buffers it lends included: see
// spawn_dispatch_workers.
// Written over the contract traits, so the future is `Send` exactly where the types it runs are: a runner that spawns it on a multi-thread runtime proves that for its own.
#[allow(clippy::future_not_send)]
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub async fn run_batch<H, Batch, C, St, Signal, Host>(
    handler: &H,
    slot: &mut Batch,
    taken: &mut H::Taken,
    scratch: &mut H::Scratch,
    encode: &mut EncodeBuf,
    places: Places<'_>,
    name: &str,
    state: &St,
    delivery: &Delivery<C>,
    host: &Host,
    failure: &DispatchFailure<Signal>,
) where
    H: BatchHandler<Batch, C, St>,
    Signal: Halt,
    Host: SendHost<C>,
{
    // The broker filled `slot`; the exchange leaves it empty for the next batch, and the
    // handler's own buffer holds this one.
    H::load(taken, slot);
    let batch = taken;
    // A batch spans many deliveries, so its context carries only subscription-scoped data, built
    // from its first delivery, or from the batch itself where the handler lends its values; the
    // shared app state is threaded the same way as on the single-message path. A batch with
    // nothing in it has nothing to settle and nothing to build a context from.
    let Some(cx) = batch.context() else { return };
    let empty = HeaderSet::new();
    let mut ctx = Context::new(name, &empty, state, cx, delivery)
        .with_failfast(&failure.shutdown)
        .with_encode_buffer(encode)
        .with_refusal_places(places)
        .with_decode_policy(failure.policies.decode);
    // See `dispatch`: the harness scope attributes `Out` publishes to their slot, and lets the
    // batch settle path record the batch it applied.
    // One extra in-flight token spans the whole dispatch: the settlements release the deliveries
    // before the batch record and the fail-fast signal below, so a harness driving to quiescence
    // cannot return into that window.
    #[cfg(feature = "testing")]
    let watcher = delivery.hooks.coordinator().cloned();
    #[cfg(feature = "testing")]
    if let Some(coordinator) = &watcher {
        harness_section(|| batch.watched());
        coordinator.enqueued();
    }
    // A batch records its call where it settles, inside the handler, so the scope hands back the
    // hooks that call owes.
    // As in `dispatch`: under the harness the handler's future lies pinned in this frame, made on
    // the first poll inside the catch.
    #[cfg(feature = "testing")]
    let (result, mut due_calls) = {
        let call = pin!(CallOnPoll::new(|| {
            handler.handle_batch(&mut *batch, scratch, &mut ctx, host)
        }));
        calls_in_harness_scope(
            harness_scope(delivery),
            observed!(delivery, AssertUnwindSafe(call).catch_unwind()),
        )
        .await
    };
    #[cfg(all(feature = "std", not(feature = "testing")))]
    let result = observed!(
        delivery,
        AssertUnwindSafe(async {
            handler
                .handle_batch(&mut *batch, scratch, &mut ctx, host)
                .await;
        })
        .catch_unwind()
    )
    .await;
    // Without `std` a panic aborts, so the handler's future runs uncaught.
    #[cfg(not(any(feature = "std", feature = "testing")))]
    let result: Result<(), Infallible> = {
        observed!(
            delivery,
            handler.handle_batch(&mut *batch, scratch, &mut ctx, host)
        )
        .await;
        Ok(())
    };
    let run_hooks = match result {
        Ok(()) => true,
        #[cfg(any(feature = "std", feature = "testing"))]
        Err(payload) => {
            // Read and dropped before anything awaits: the payload is not `Sync`.
            let reason = panic_reason(payload.as_ref());
            drop(payload);
            let policy = failure.policies.panic;
            let messages = batch.recover(failure.policies.decode, &ctx);
            error!(
                target: "ruststream::dispatch",
                subscription = %name,
                panic = %reason,
                messages,
                policy = policy.name(),
                "batch handler panicked",
            );
            // Settled outside the catch, like the settle in `dispatch`: a second panic here
            // fails the service.
            let left = batch.settle_left(policy.settlement(), name, delivery, host);
            #[cfg(feature = "testing")]
            {
                let ((), due) = calls_in_harness_scope(harness_scope(delivery), left).await;
                due_calls.extend(due);
            }
            #[cfg(not(feature = "testing"))]
            left.await;
            let fail_fast = policy == FailurePolicy::FailFast;
            if fail_fast {
                failure
                    .shutdown
                    .fail(name, &format!("batch handler panicked: {reason}"));
            }
            !fail_fast
        }
    };
    // As on the single-message path: a batch that registered no hook pays the branch.
    if run_hooks && ctx.has_hooks() {
        for fut in ctx.take_settle_hooks() {
            detach_continuation!(host, fut);
        }
    }
    // The hooks a test registered on this subscription run once the call is settled, inside the
    // dispatch's own in-flight count, so a publish returns only after they are done.
    #[cfg(feature = "testing")]
    if let Some(coordinator) = &watcher {
        coordinator.run_calls(due_calls).await;
        coordinator.consumed();
    }
}
