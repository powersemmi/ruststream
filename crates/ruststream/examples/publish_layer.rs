//! A publish layer: app-wide middleware around every publish a handler makes, here a header that
//! names the service. The scenario is a test.
//!
//! ```text
//! cargo test --example publish_layer --features testing,macros,memory,json
//! ```

// A plain build compiles the services; the tests that use them exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::error::Error;

use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "receipts")]
struct Receipt {
    order_id: u64,
}

// --8<-- [start:layer]
/// Names the service on every message it publishes that names none.
#[derive(Clone)]
struct Origin {
    service: &'static str,
}

impl PublishLayer for Origin {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if !out.headers().contains("origin") {
            out.headers_mut().insert("origin", self.service);
        }
        next.run(out).await
    }
}
// --8<-- [end:layer]

mod service {
    use std::error::Error;

    use ruststream::Headers;
    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Order, Origin, Receipt};

    // --8<-- [start:app]
    #[subscriber("orders", reply)]
    async fn issue_receipt(order: &Order) -> Receipt {
        Receipt { order_id: order.id }
    }

    fn app() -> impl App {
        RustStream::new(AppInfo::new("billing", "0.1.0"))
            // The replies and the `Out` slot publishes of the handlers below pass through it.
            .publish_layer(Origin { service: "billing" })
            .with_broker(MemoryBroker::new(), |b| b.include(issue_receipt))
    }
    // --8<-- [end:app]

    #[tokio::test]
    async fn the_receipt_names_its_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 7 })
            .to("orders")
            .publish()
            .await?;

        broker
            .published::<Receipt>("receipts")
            .assert_called_once()
            .with(&Receipt { order_id: 7 })
            .with_header("origin", "billing");
        Ok(())
    }

    #[subscriber("orders")]
    async fn reject(_order: &Order) -> HandlerOutcome {
        HandlerOutcome::retry()
    }

    #[tokio::test]
    async fn the_dead_letter_keeps_the_header_it_came_with() -> Result<(), Box<dyn Error>> {
        let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
            .publish_layer(Origin { service: "billing" })
            .with_broker(MemoryBroker::new(), |b| {
                b.include(reject)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter("orders.dead")
            });
        let tb = TestApp::start(app).await?;
        let broker = tb.broker::<MemoryBroker>();
        let mut headers = Headers::new();
        headers.insert("origin", "shop");
        broker
            .message(&Order { id: 7 })
            .with_headers(headers)
            .to("orders")
            .publish()
            .await?;

        broker
            .published::<Order>("orders.dead")
            .assert_called_once()
            .with_header("origin", "shop");
        Ok(())
    }
}

mod routed {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;
    use serde::{Deserialize, Serialize};

    use super::{Order, Origin, Receipt};

    #[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
    struct Audit {
        order_id: u64,
    }

    // --8<-- [start:router]
    #[derive(OutSlot)]
    #[publishes(Audit)]
    struct Trail;

    #[subscriber("orders", reply)]
    async fn issue_receipt(order: &Order) -> Receipt {
        Receipt { order_id: order.id }
    }

    #[subscriber("orders.cancelled")]
    async fn record_cancellation(
        order: &Order,
        Out(trail): Out<impl Publisher, Trail>,
    ) -> HandlerOutcome {
        let audit = Audit { order_id: order.id };
        if trail.message(&audit).to("audit").publish().await.is_err() {
            return HandlerOutcome::retry();
        }
        HandlerOutcome::ack()
    }

    /// Everything the orders module publishes passes through its layer, retry copies and dead
    /// letters too.
    fn orders() -> impl RouterDef<MemoryBroker> {
        Router::new()
            .publish_layer(Origin { service: "billing" })
            .include(issue_receipt)
            .include(record_cancellation)
            .out(Trail, Publish)
            .build()
    }

    #[subscriber("payments", reply)]
    async fn confirm_payment(order: &Order) -> Receipt {
        Receipt { order_id: order.id }
    }

    fn payments() -> impl RouterDef<MemoryBroker> {
        Router::new()
            .publish_layer(Origin { service: "billing" })
            .include(confirm_payment)
            .build()
    }

    fn app() -> impl App {
        RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include_router(orders()).include_router(payments())
        })
    }
    // --8<-- [end:router]

    #[tokio::test]
    async fn the_reply_and_the_slot_name_their_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 7 })
            .to("orders")
            .publish()
            .await?;
        broker
            .message(&Order { id: 8 })
            .to("orders.cancelled")
            .publish()
            .await?;

        broker
            .published::<Receipt>("receipts")
            .assert_called_once()
            .with(&Receipt { order_id: 7 })
            .with_header("origin", "billing");
        tb.out::<Trail>()
            .assert_called_once()
            .with_header("origin", "billing")
            .decoded_as::<Audit>()
            .with(&Audit { order_id: 8 });
        Ok(())
    }

    #[tokio::test]
    async fn the_payment_receipt_names_its_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 9 })
            .to("payments")
            .publish()
            .await?;

        broker
            .published::<Receipt>("receipts")
            .assert_called_once()
            .with(&Receipt { order_id: 9 })
            .with_header("origin", "billing");
        Ok(())
    }
}

// The scenarios are the tests above; the command in the header runs them.
fn main() {}
