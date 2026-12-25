//! Unit-test a service with the in-process [`TestApp`](ruststream::testing::TestApp) harness.
//!
//! The harness drives a built application with no network `connect` and no server: it injects input
//! through the broker bus, records what each handler received and how it settled, and exposes
//! per-broker assertions. `MemoryBroker` is a real broker here, not a test double - the harness
//! drives it (or any broker) through the same dispatch path the production runtime uses.
//!
//! ```text
//! cargo run --example testing --features testing,macros,memory,json
//! ```

use std::error;

use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

// --8<-- [start:app]
#[derive(Outgoing, Serialize, Deserialize, PartialEq, Debug)]
struct Order {
    id: u64,
}

#[derive(Outgoing, Serialize, Deserialize, PartialEq, Debug)]
#[outgoing(name = "receipts")]
struct Receipt {
    order_id: u64,
}

/// Replies to every order with its receipt.
#[subscriber("orders", reply)]
async fn handle_order(order: &Order) -> Receipt {
    Receipt { order_id: order.id }
}

/// Builds the service: one broker and the order handler.
fn service() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(handle_order))
}
// --8<-- [end:app]

// --8<-- [start:test]
#[tokio::main]
async fn main() -> Result<(), Box<dyn error::Error>> {
    let tb = TestApp::start(service()).await?;

    // Inject an order; the publish drives the handler to a standstill before returning.
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 42 })
        .to("orders")
        .publish()
        .await?;

    // The handler ran once, decoded the order, and acked.
    tb.broker::<MemoryBroker>()
        .subscriber("orders")
        .assert_called_once()
        .with(&Order { id: 42 })
        .settled(HandlerOutcome::ack());

    // The reply went out as the matching receipt.
    tb.broker::<MemoryBroker>()
        .published::<Receipt>("receipts")
        .assert_called_once()
        .with(&Receipt { order_id: 42 });

    println!("ok: the handler acked and replied with a receipt");
    Ok(())
}
// --8<-- [end:test]
