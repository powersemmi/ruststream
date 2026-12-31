//! The tokio runner's integration suite, one test binary: each directory is named for the module of
//! the crate it covers.

#[path = "../../runtime/tests/support/common.rs"]
mod common;
// Only the wrapped subscriber is used here, under a redelivery address of this crate's own.
#[allow(dead_code)]
#[path = "../../runtime/tests/support/copied_queue.rs"]
mod copied_queue;
#[path = "../../runtime/tests/support/log_capture.rs"]
mod log_capture;
#[path = "../../runtime/tests/support/one_at_a_time.rs"]
mod one_at_a_time;

mod app;
mod buffered;
mod copies_elsewhere;
mod dispatch;
mod shutdown;
mod time;
