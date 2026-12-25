//! The `embedded` tests: each file is a module of it.

// The gate that forms a batch, shared with the facade's embedded suites.
// The device `TestApp` is not `Send`: the harness polls the app inside the test's future.
#[allow(clippy::future_not_send)]
#[path = "../../../ruststream/tests/support/embedded_batch.rs"]
mod embedded_batch;

mod app;
mod batch_carried;
mod batch_continuation;
mod batch_dead_letter;
mod batch_encode;
mod batch_error;
mod batch_input;
mod batch_lanes;
mod batch_out;
mod batch_out_retry;
mod batch_reply;
mod batch_retry;
mod bindable;
mod continuation;
mod continuation_local;
mod dead_letter;
mod encode_capacity;
mod error;
mod error_local;
mod error_reply;
mod input;
mod manual;
mod out_continuation;
mod quiescence;
mod readiness;
mod requests;
mod retry;
mod retry_moved;
mod retry_startup;
mod spill;
mod stand_ins;
