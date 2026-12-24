//! Only the framework makes a `FromFramework`: its one field is private.

use ruststream::{FromFramework, OutgoingMessage, Publisher};

async fn announce<P: Publisher>(publisher: &P) {
    let message = OutgoingMessage::new("orders", b"{}".as_slice());
    let _ = publisher.send(message, None, FromFramework(())).await;
}

fn main() {}
