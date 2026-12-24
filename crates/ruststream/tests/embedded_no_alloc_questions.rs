//! Questions on the build without `alloc`: a handler that answers through `ToRequester`, and one
//! that asks through a slot and reads the answer, under an allocator that fails the framework's
//! own allocations.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;

use assert_no_alloc::AllocDisabler;
use futures::executor::block_on;
use ruststream::memory::local::LocalMemoryBus;

#[path = "support/device_questions.rs"]
mod device_questions;

use device_questions::{Bus, a_handler_asks_through_its_slot, an_answer_goes_to_its_address};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

static ANSWERING: LocalMemoryBus<4> = LocalMemoryBus::new();
static ASKING: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_reply_goes_to_the_address_of_the_question_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(an_answer_goes_to_its_address(Bus::new(&ANSWERING)))
}

#[test]
fn a_handler_asks_and_reads_the_answer_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(a_handler_asks_through_its_slot(Bus::new(&ASKING)))
}
