//! The conformance suites run against the reference broker, one test binary: each file is a module
//! of it.

#[path = "../../runtime/tests/support/carrying.rs"]
mod carrying;
#[path = "../../runtime/tests/support/one_at_a_time.rs"]
mod one_at_a_time;

mod capabilities;
mod harness;
mod in_process;
mod message_shape;
