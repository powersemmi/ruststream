//! What a broker crate of the device variant names through the facade alone, on a build without
//! `alloc`: the cause of a refused settlement, the fixed headers and buffers and their rooms, the
//! lock the build's runtime picks, the framework's diagnostics, and the guard against a heap
//! framework.

#![cfg(not(ruststream_alloc))]

use core::fmt::Error as FmtError;
use std::any::type_name;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use ruststream::diagnostics::warn;
use ruststream::runtime::{
    BatchSize, BindCell, EmbeddedBindable, EmbeddedBound, IfSend, OwnedName, Registration,
    RegistrationsFull,
};
#[allow(
    deprecated,
    reason = "the facade keeps naming the deprecated type until it is removed"
)]
use ruststream::testing::embedded::TestBrokers;
use ruststream::{
    AckError, BATCH_CAPACITY, BatchVec, BufferFull, Cause, FixedBuf, FixedBufOf, FixedBufView,
    FixedHeaders, HEADER_BYTES, HEADER_ENTRIES, Headers, HeadersFull, NameText, PAYLOAD_CAPACITY,
    PairError, PayloadBuf, WireFailure,
};

// The facade of this build is the device variant, so the guard a broker crate of that variant
// writes expands to nothing.
ruststream::if_heap_variant! {
    compile_error!("the facade reports the heap variant on a build without `alloc`");
}

/// A client failure of a broker on a device: a short kind and the client's code.
fn link_down() -> Cause {
    Cause::new("link down", 7)
}

/// The name of a queue, as a descriptor of the device build holds it.
const fn queue() -> NameText {
    "orders"
}

#[test]
fn a_refused_settlement_carries_the_cause_the_broker_named() {
    let refused = AckError::Broker(link_down());
    let AckError::Broker(cause) = refused else {
        panic!("the broker's refusal is a broker error");
    };
    assert_eq!((cause.kind(), cause.code()), ("link down", 7));

    let unpaired = PairError::new(link_down());
    assert!(unpaired.to_string().contains("link down"), "{unpaired}");
}

#[test]
fn the_headers_of_a_message_hold_the_rooms_the_build_names() {
    let mut headers: Headers = FixedHeaders::<HEADER_ENTRIES, HEADER_BYTES>::new();
    for entry in 0..HEADER_ENTRIES {
        let name = ["a", "b", "c", "d", "e", "f", "g", "h"][entry];
        headers
            .insert(name, b"1")
            .expect("the map has room for this entry");
    }
    assert_eq!(headers.insert("one-too-many", b"1"), Err(HeadersFull));
}

#[test]
fn a_payload_buffer_holds_the_room_the_build_names() {
    let mut payload: PayloadBuf = FixedBuf::<PAYLOAD_CAPACITY>::new();
    payload
        .extend_from_slice(&[0; PAYLOAD_CAPACITY])
        .expect("the payload fits its room");
    assert_eq!(payload.extend_from_slice(&[0]), Err(BufferFull));

    let mut frame = FixedBufOf::<[u8; 4]>::new();
    let view: &mut FixedBufView = &mut frame;
    view.extend_from_slice(b"ping")
        .expect("the frame fits its room");
    assert_eq!(view.as_slice(), b"ping");
}

#[test]
fn a_batch_holds_the_room_the_build_names() {
    let mut batch = BatchVec::<u8>::new();
    for _ in 0..BATCH_CAPACITY {
        batch.push(0).expect("the batch has room");
    }
    assert_eq!(batch.push(0), Err(0));
}

#[test]
fn a_device_build_shares_state_without_a_lock() {
    // A device runs one executor, so the build picks the sharing that costs nothing.
    type Shared = IfSend<Arc<Cell<u32>>, Rc<Cell<u32>>>;
    assert_eq!(type_name::<Shared>(), type_name::<Rc<Cell<u32>>>());
}

#[test]
fn a_broker_reports_through_the_logger_the_app_selected() {
    let code = 7;
    // No logger is selected here, so the event costs nothing and shows nowhere.
    warn!(target: "ruststream::device", code = code, "a read of the connection failed");
}

#[test]
fn the_names_and_errors_of_the_device_build_are_named_through_the_facade() {
    let owned = OwnedName::try_from(queue()).expect("the name fits its room");
    assert_eq!(&*owned, "orders");

    let full = WireFailure::<FmtError>::Full(BufferFull);
    assert!(matches!(full, WireFailure::Full(_)));

    let taken = RegistrationsFull;
    assert_eq!(taken.to_string(), RegistrationsFull.to_string());
}

/// The items the embedded runner's signatures name, nameable where a service writes them.
#[allow(dead_code, clippy::type_complexity)]
#[allow(
    deprecated,
    reason = "the facade keeps naming the deprecated type until it is removed"
)]
fn named<Reg: Registration>(
    _: Option<(
        BatchSize<1>,
        &BindCell<Reg::Broker>,
        EmbeddedBindable<Reg::Broker>,
        EmbeddedBound<Reg::Broker, ()>,
        TestBrokers<'_>,
    )>,
) {
}
