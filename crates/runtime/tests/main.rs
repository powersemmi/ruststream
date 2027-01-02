//! The runtime's integration suite, one test binary: each directory is named for the module of
//! the crate it covers.

#[path = "support/bare_queue.rs"]
mod bare_queue;
#[path = "support/carrying.rs"]
mod carrying;
#[path = "support/common.rs"]
mod common;
#[path = "support/copied_queue.rs"]
mod copied_queue;
#[cfg(feature = "json")]
#[path = "support/local_run.rs"]
mod local_run;
#[path = "support/log_capture.rs"]
mod log_capture;
#[path = "support/one_at_a_time.rs"]
mod one_at_a_time;
#[path = "support/priority_broker.rs"]
mod priority_broker;

mod batch;
mod codec;
mod context;
mod counts;
mod debug_forms;
mod dispatch;
mod extract;
mod failure;
mod handle;
mod in_messages;
mod inject;
mod input;
mod lifecycle;
mod local_out;
mod local_reply;
mod poll_diagnostics;
mod publish;
mod publishing;
mod retry;
mod router;
mod settings;
