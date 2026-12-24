//! `Publisher::send` is the method a broker implements: a service has no value for its last
//! argument, and the error names it.

use ruststream::OutgoingMessage;
use ruststream::memory::prelude::*;

async fn announce<P: Publisher>(publisher: &P) {
    let message = OutgoingMessage::new("orders", b"{}".as_slice());
    let _ = publisher.send(message, None).await;
}

fn main() {}
