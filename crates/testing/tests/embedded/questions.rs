//! Questions on a device service with a heap: a handler that answers through `ToRequester`, and one
//! that asks through a slot and reads the answer.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]

use std::error::Error;

use embassy_futures::block_on;
use ruststream::BytesMut;
use ruststream::codec::{Codec, CodecError, JsonCodec};
use serde::Serialize;
use serde::de::DeserializeOwned;

#[path = "../../../ruststream/tests/support/device_questions.rs"]
mod device_questions;

use device_questions::{
    Bus, a_handler_asks_through_its_slot, an_answer_goes_to_its_address,
    the_mount_reads_the_answers_with,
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
fn a_reply_goes_to_the_address_of_the_question() -> Result<(), Box<dyn Error>> {
    block_on(an_answer_goes_to_its_address(Bus::new()))
}

#[test]
fn a_handler_asks_and_reads_the_answer() -> Result<(), Box<dyn Error>> {
    block_on(a_handler_asks_through_its_slot(Bus::new()))
}

#[test]
fn the_mount_names_the_codec_of_the_answers() -> Result<(), Box<dyn Error>> {
    block_on(the_mount_reads_the_answers_with(Bus::new(), Tens))
}
