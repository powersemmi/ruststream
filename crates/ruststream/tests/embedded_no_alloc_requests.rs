//! Requests on the build without `alloc`: a handler that responds through `ToRequester`, and one
//! that sends a request through a slot and reads the response, under an allocator that fails the
//! framework's own allocations.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;

use assert_no_alloc::AllocDisabler;
use futures::executor::block_on;
use ruststream::codec::{CodecError, CodecFailure, PostcardCodec, SliceCodec};
use ruststream::memory::local::LocalMemoryBus;
use serde::Serialize;
use serde::de::DeserializeOwned;

#[path = "support/device_requests.rs"]
mod device_requests;

use device_requests::{
    Bus, a_handler_sends_a_request_through_its_slot, a_response_goes_to_its_address,
    the_mount_reads_the_responses_with,
};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

static RESPONDING: LocalMemoryBus<4> = LocalMemoryBus::new();
static REQUESTING: LocalMemoryBus<4> = LocalMemoryBus::new();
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
        match bytes {
            [digit @ b'0'..=b'9'] => PostcardCodec.decode(&[(digit - b'0') * 10]),
            _ => Err(CodecError::Decode(CodecFailure::Syntax)),
        }
    }
}

#[test]
fn a_reply_goes_to_the_address_of_the_request_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(a_response_goes_to_its_address(Bus::new(&RESPONDING)))
}

#[test]
fn a_handler_sends_a_request_and_reads_the_response_without_allocation()
-> Result<(), Box<dyn Error>> {
    block_on(a_handler_sends_a_request_through_its_slot(Bus::new(
        &REQUESTING,
    )))
}

#[test]
fn the_mount_names_the_codec_of_the_responses_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(the_mount_reads_the_responses_with(Bus::new(&READING), Tens))
}
