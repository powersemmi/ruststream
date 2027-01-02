//! The counts a registration declares that make no sense at zero, refused once, at startup, before
//! anything subscribes.

use ruststream_core::RetryDeclaration;
use thiserror::Error;

use crate::copied::{CopiedName, diagnostic_name};
use crate::dispatch::{Placement, Workers};
use crate::lifecycle::BoxError;
use crate::redelivery::{ScopeDelivery, startup_failure};

const BATCH: &str = "a batch holds at least one message";
const WORKERS: &str =
    "at least one worker handles the deliveries; leave the step out to handle one at a time";
const THREADS: &str =
    "at least one thread handles the deliveries; leave the step out to handle one at a time";
#[cfg(feature = "poll-diagnostics")]
const SAMPLING: &str = "one poll in at least one is timed; write 1 to time every poll";
const ATTEMPTS: &str =
    "a message is delivered at least once; write 1 to deliver it once and no more";

#[derive(Debug, Error)]
#[error("subscription `{subscription}`: `{step}(0)` cannot be applied: {reason}")]
struct ZeroCountError {
    subscription: CopiedName,
    step: &'static str,
    reason: &'static str,
}

fn refused(subscription: &str, step: &'static str, reason: &'static str) -> BoxError {
    startup_failure(
        step,
        subscription,
        ZeroCountError {
            subscription: diagnostic_name(subscription),
            step,
            reason,
        },
    )
}

/// Refuses a zero among the counts a runner reads: the workers or threads, the batch size and the
/// sampling interval of the app's poll diagnostics. A runner calls it before it opens the
/// subscription.
///
/// # Errors
///
/// The first count that is zero, named with the subscription and the step that declares it.
#[doc(hidden)]
// Only the sampling interval is read off the scope.
#[cfg_attr(not(feature = "poll-diagnostics"), allow(unused_variables))]
pub fn check_counts(
    subscription: &str,
    workers: Workers,
    batch_size: Option<usize>,
    scope: &ScopeDelivery,
) -> Result<(), BoxError> {
    if batch_size == Some(0) {
        return Err(refused(subscription, "batch", BATCH));
    }
    if workers.count() == 0 {
        let (step, reason) = match (workers.placement(), workers.by_key()) {
            (Placement::Runtime, false) => ("workers", WORKERS),
            (Placement::Runtime, true) => ("workers_by_key", WORKERS),
            (Placement::Threads, false) => ("threads", THREADS),
            (Placement::Threads, true) => ("threads_by_key", THREADS),
        };
        return Err(refused(subscription, step, reason));
    }
    #[cfg(feature = "poll-diagnostics")]
    if scope.poll().interval() == 0 {
        return Err(refused(subscription, "sample_every", SAMPLING));
    }
    Ok(())
}

/// Refuses a declaration of no delivery at all.
pub(crate) fn check_attempts(
    subscription: &str,
    declaration: &RetryDeclaration,
) -> Result<(), BoxError> {
    if declaration.max_attempts() == Some(0) {
        return Err(refused(subscription, "max_attempts", ATTEMPTS));
    }
    Ok(())
}

// Without `alloc` the text goes to the log, and the error carries the name of the step.
#[cfg(all(test, not(ruststream_alloc)))]
mod tests {
    use core::fmt::Write;

    use super::*;

    #[test]
    fn a_refusal_without_a_heap_names_the_step() {
        let scope = ScopeDelivery::new();
        for (workers, batch_size, step) in [
            (Workers::sequential(), Some(0), "batch"),
            (Workers::pool(0), None, "workers"),
        ] {
            let refused =
                check_counts("jobs", workers, batch_size, &scope).expect_err("a zero is refused");
            let mut text = heapless::String::<128>::new();
            write!(text, "{refused}").expect("the step fits");
            assert!(text.contains(step), "{text}");
        }
    }
}
