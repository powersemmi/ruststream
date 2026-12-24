//! Questions on the build without `alloc`: a handler that answers through `ToRequester`, and one
//! that asks through a slot and reads the answer, under an allocator that fails the framework's
//! own allocations.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;

use assert_no_alloc::AllocDisabler;
use futures::executor::block_on;
use ruststream::codec::{CodecError, PostcardCodec, SliceCodec};
use ruststream::memory::local::LocalMemoryBus;
use serde::Serialize;
use serde::de::DeserializeOwned;

#[path = "support/device_questions.rs"]
mod device_questions;

use device_questions::{
    Bus, a_handler_asks_through_its_slot, an_answer_goes_to_its_address,
    the_mount_reads_the_answers_with,
};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

static ANSWERING: LocalMemoryBus<4> = LocalMemoryBus::new();
static ASKING: LocalMemoryBus<4> = LocalMemoryBus::new();
static READING: LocalMemoryBus<4> = LocalMemoryBus::new();

/// The format of the link: a digit that counts tens.
#[derive(Clone)]
struct Tens;

impl SliceCodec for Tens {
    type Frame<'a> = ();

    fn frame<'a>(&'a self, _payload: &'a [u8]) -> Result<(), CodecError> {
        Ok(())
    }

    fn encode_slice<T: Serialize>(&self, value: &T, out: &mut [u8]) -> Result<usize, CodecError> {
        PostcardCodec.encode_slice(value, out)
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        let digit = bytes.first().copied().unwrap_or(b'0') - b'0';
        PostcardCodec.decode(&[digit * 10])
    }
}

#[test]
fn a_reply_goes_to_the_address_of_the_question_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(an_answer_goes_to_its_address(Bus::new(&ANSWERING)))
}

#[test]
fn a_handler_asks_and_reads_the_answer_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(a_handler_asks_through_its_slot(Bus::new(&ASKING)))
}

#[test]
fn the_mount_names_the_codec_of_the_answers_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(the_mount_reads_the_answers_with(Bus::new(&READING), Tens))
}
