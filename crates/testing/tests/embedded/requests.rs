//! Requests on a device service with a heap: a handler that responds through `ToRequester`, and one
//! that sends a request through a slot and reads the response.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]

use std::error::Error;

use embassy_futures::block_on;
use ruststream::BytesMut;
use ruststream::codec::{Codec, CodecError, JsonCodec};
use serde::Serialize;
use serde::de::DeserializeOwned;

#[path = "../../../ruststream/tests/support/device_requests.rs"]
mod device_requests;

use device_requests::{
    Bus, a_handler_sends_a_request_through_its_slot, a_response_goes_to_its_address,
    the_mount_reads_the_responses_with,
};

/// The format of the link: a digit that counts tens.
#[derive(Clone)]
struct Tens;

impl Codec for Tens {
    type Frame<'a> = ();

    fn frame<'a>(&'a self, _payload: &'a [u8]) -> Result<(), CodecError> {
        Ok(())
    }

    fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
        JsonCodec.encode(value)
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        JsonCodec.decode(&[bytes, b"0"].concat())
    }
}

#[test]
fn a_reply_goes_to_the_address_of_the_request() -> Result<(), Box<dyn Error>> {
    block_on(a_response_goes_to_its_address(Bus::new()))
}

#[test]
fn a_handler_sends_a_request_and_reads_the_response() -> Result<(), Box<dyn Error>> {
    block_on(a_handler_sends_a_request_through_its_slot(Bus::new()))
}

#[test]
fn the_mount_names_the_codec_of_the_responses() -> Result<(), Box<dyn Error>> {
    block_on(the_mount_reads_the_responses_with(Bus::new(), Tens))
}
