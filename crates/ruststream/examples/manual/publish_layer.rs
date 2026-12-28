//! The service of `examples/publish_layer.rs` written without the `macros` feature. The layer is
//! the same code in both forms; only the handler and its mounting differ.
//!
//! ```text
//! cargo test --example manual_publish_layer --no-default-features --features testing,memory,json,tokio
//! ```

// A plain build compiles the services; the tests that use them exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ruststream::memory::prelude::*;
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishLayer, PublishNext,
    PublishPipeline,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct Order {
    id: u64,
}

// `#[derive(Outgoing)]` with no `name`, by hand: the call site names the destination.
impl OutgoingDestination for Order {
    type Form = CallerName;
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct Receipt {
    order_id: u64,
}

// `#[outgoing(name = "receipts")]` by hand: the type fixes its destination.
impl OutgoingDestination for Receipt {
    type Form = FixedName;

    const DESTINATION: &'static str = "receipts";
}

impl MessageHeaders for Receipt {
    type Contract = NoHeaders;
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

// --8<-- [start:bare-layer]
/// Adds up the payload bytes of the publishes that succeeded.
#[derive(Clone, Default)]
struct SentBytes {
    total: Arc<AtomicU64>,
}

impl SentBytes {
    fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }
}

impl BarePublishLayer for SentBytes {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let bytes = out.payload().len() as u64;
        next.run(out).await?;
        self.total.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
}
// --8<-- [end:bare-layer]

mod sent {
    use std::error::Error;
    use std::future::ready;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Order, Receipt, SentBytes};

    // --8<-- [start:bare-app]
    struct IssueReceipt;

    impl Handle<Order, Receipt> for IssueReceipt {
        fn handle(
            &self,
            order: &Order,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<Receipt, HandlerOutcome>> {
            ready(Ok(Receipt { order_id: order.id }))
        }
    }

    fn app(sent: SentBytes) -> impl App {
        RustStream::new(AppInfo::new("billing", "0.1.0"))
            .publish_layer(sent)
            .with_broker(MemoryBroker::new(), |b| {
                b.include(subscriber("orders", IssueReceipt).reply().build())
            })
    }
    // --8<-- [end:bare-app]

    #[tokio::test]
    async fn the_sent_bytes_are_counted() -> Result<(), Box<dyn Error>> {
        let sent = SentBytes::default();
        let tb = TestApp::start(app(sent.clone())).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 7 })
            .to("orders")
            .publish()
            .await?;

        assert_eq!(sent.total(), br#"{"order_id":7}"#.len() as u64);
        Ok(())
    }
}

mod service {
    use std::error::Error;
    use std::future::ready;

    use ruststream::Headers;
    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Order, Origin, Receipt};

    // --8<-- [start:app]
    struct IssueReceipt;

    impl Handle<Order, Receipt> for IssueReceipt {
        fn handle(
            &self,
            order: &Order,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<Receipt, HandlerOutcome>> {
            ready(Ok(Receipt { order_id: order.id }))
        }
    }

    fn app() -> impl App {
        RustStream::new(AppInfo::new("billing", "0.1.0"))
            // The replies and the `Out` slot publishes of the handlers below pass through it.
            .publish_layer(Origin { service: "billing" })
            .with_broker(MemoryBroker::new(), |b| {
                b.include(subscriber("orders", IssueReceipt).reply().build())
            })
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

    struct Reject;

    impl Handle<Order, ()> for Reject {
        fn handle(
            &self,
            _order: &Order,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<(), HandlerOutcome>> {
            ready(Err(HandlerOutcome::retry()))
        }
    }

    #[tokio::test]
    async fn the_dead_letter_keeps_the_header_it_came_with() -> Result<(), Box<dyn Error>> {
        let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
            .publish_layer(Origin { service: "billing" })
            .with_broker(MemoryBroker::new(), |b| {
                b.include(subscriber("orders", Reject).build())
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
    use std::future::ready;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;
    use serde::{Deserialize, Serialize};

    use super::{Order, Origin, Receipt};

    #[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
    struct Audit {
        order_id: u64,
    }

    impl OutgoingDestination for Audit {
        type Form = CallerName;
    }

    impl MessageHeaders for Audit {
        type Contract = NoHeaders;
    }

    // --8<-- [start:router]
    struct Trail;

    impl OutSlot for Trail {
        const NAME: &'static str = "Trail";
        type Destination = Names;
    }

    impl PublishedThrough<Trail> for Audit {}

    struct IssueReceipt;

    impl Handle<Order, Receipt> for IssueReceipt {
        fn handle(
            &self,
            order: &Order,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<Receipt, HandlerOutcome>> {
            ready(Ok(Receipt { order_id: order.id }))
        }
    }

    struct RecordCancellation;

    impl<T> Handle<Order, (), Outs<(T,)>> for RecordCancellation
    where
        T: OutEntry<Trail, Wire: Publisher>,
    {
        async fn handle(
            &self,
            order: &Order,
            outs: &Outs<(T,)>,
            _ctx: &mut Context<'_>,
        ) -> Result<(), HandlerOutcome> {
            let audit = Audit { order_id: order.id };
            if outs
                .get(Trail)
                .message(&audit)
                .to("audit")
                .publish()
                .await
                .is_err()
            {
                return Err(HandlerOutcome::retry());
            }
            Ok(())
        }
    }

    /// Everything the orders module publishes passes through its layer, retry copies and dead
    /// letters too.
    fn orders() -> impl RouterDef<MemoryBroker> {
        Router::new()
            .publish_layer(Origin { service: "billing" })
            .include(subscriber("orders", IssueReceipt).reply().build())
            .include(subscriber("orders.cancelled", RecordCancellation).build())
            .out(Trail, Publish)
            .build()
    }

    fn payments() -> impl RouterDef<MemoryBroker> {
        Router::new()
            .publish_layer(Origin { service: "billing" })
            .include(subscriber("payments", IssueReceipt).reply().build())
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
