//! The in-memory broker's integration suite, one test binary: each file is a module of it.

#[path = "../../runtime/tests/support/one_at_a_time.rs"]
mod one_at_a_time;

mod broker;
mod local_conformance;
mod pattern;
mod retention;
mod shutdown;
mod sources;
