//! The order-confirmation handler of the routed-service example, written without the `macros`
//! feature. `#[subscriber(MemorySource::new("orders"), reply("confirmations"))]` mints a reply
//! definition, and `subscriber(..).reply().to(..)` builds the same one from values: the same
//! broker descriptor as the source, the same reply channel, and the body's
//! `Result<Confirmation, HandlerOutcome>` return as the `Handle` method's own signature. `include`
//! mounts it exactly as it mounts a generated one.
//!
//! The application state a body reads is the last axis of its `Handle` impl; this one reads a
//! `Repository`, so the mount checks that state against the app's.
//!
//! ```text
//! cargo run --example manual_routed_service_orders --no-default-features --features testing,memory,json,tokio
//! cargo test --example manual_routed_service_orders --no-default-features --features testing,memory,json,tokio
//! ```

use std::collections::HashSet;
use std::error::Error;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::task;

/// An order placed by a customer, delivered on the `orders` channel.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[cfg_attr(test, derive(Serialize))]
struct Order {
    id: u64,
    customer: String,
    item: String,
    quantity: u32,
}

/// The reply published to `confirmations` for each accepted or rejected order.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
struct Confirmation {
    order_id: u64,
    accepted: bool,
}

// The reply declares no destination of its own, so the chain's `.to(..)` names it.
impl OutgoingDestination for Confirmation {
    type Form = CallerName;
}

/// The service's error type. `is_transient` is what lets the handler distinguish a retryable blip
/// (ask for redelivery) from a permanent failure (drop the message).
#[derive(Debug, thiserror::Error)]
enum ServiceError {
    #[error("repository is temporarily unavailable")]
    Unavailable,
    #[error("order {0} asks for more items than one order may carry")]
    OverLimit(u64),
}

impl ServiceError {
    const fn is_transient(&self) -> bool {
        matches!(self, Self::Unavailable)
    }
}

/// The most items the store accepts in one order.
const MAX_QUANTITY: u32 = 1_000;

/// A stand-in persistence layer, opened once by the startup hook and shared with every handler as
/// the application state.
#[derive(Debug, Default)]
struct Repository {
    orders: Mutex<HashSet<u64>>,
    // Flips on every `record_order` so one call in two fails transiently, which exercises the
    // retry path deterministically rather than depending on real flakiness.
    fail_next: AtomicBool,
}

impl Repository {
    async fn open() -> Result<Self, ServiceError> {
        task::yield_now().await; // stands in for the network round trip
        Ok(Self::default())
    }

    async fn record_order(&self, id: u64, quantity: u32) -> Result<(), ServiceError> {
        task::yield_now().await;
        if quantity > MAX_QUANTITY {
            return Err(ServiceError::OverLimit(id));
        }
        if self.fail_next.fetch_xor(true, Ordering::Relaxed) {
            return Err(ServiceError::Unavailable);
        }
        self.orders.lock().expect("orders lock").insert(id);
        Ok(())
    }
}

/// Confirms an order and replies on `confirmations`.
///
/// Bound through the broker's own descriptor form, `MemorySource::new("orders")`, rather than a
/// bare name - the slot where a real broker takes its own descriptor (a NATS `SubscribeOptions`,
/// say). Returning `Result<Confirmation, HandlerOutcome>` keeps control of the acknowledgement:
/// `Ok` publishes the reply and acks, while `Err` publishes nothing and hands the dispatcher a
/// [`HandlerOutcome`] - here, retry on a transient store error and drop on a permanent one.
/// `.to(..)` names the reply channel; its publisher is wired on the same chain.
// --8<-- [start:descriptor]
struct Confirm;

// The state is named on the body, not on a definition: this one reads a `Repository`, so it is a
// `Handle` for that state alone and mounts only on an application that carries it.
impl Handle<Order, Confirmation, (), (), Repository> for Confirm {
    async fn handle(
        &self,
        order: &Order,
        _outs: &(),
        ctx: &mut Context<'_, (), Repository>,
    ) -> Result<Confirmation, HandlerOutcome> {
        let repo = ctx.state();
        tracing::debug!(
            order = order.id,
            customer = %order.customer,
            item = %order.item,
            "confirming order"
        );
        match repo.record_order(order.id, order.quantity).await {
            Ok(()) => Ok(Confirmation {
                order_id: order.id,
                accepted: order.quantity > 0,
            }),
            Err(e) if e.is_transient() => {
                tracing::warn!(order = order.id, "store busy, asking for redelivery");
                Err(HandlerOutcome::retry())
            }
            Err(e) => {
                tracing::error!(order = order.id, error = %e, "dropping order");
                Err(HandlerOutcome::drop())
            }
        }
    }
}

/// The mount, and the whole declaration the attribute's clauses carried: the broker's own
/// descriptor as the source, `.to(..)` for the reply channel, and `.describe(..)` for the sentence
/// the attribute lifts off the handler's doc comment. Who publishes the reply is wiring rather
/// than declaration, so it lives on the mount chain on both paths: `.out_reply(Publish)` names
/// the position the returned value leaves through and the policy that carries it, which pairs with
/// the connected broker at startup and encodes with the default codec. The definition says what it
/// replies with and where; the chain says who sends it.
fn confirm_route() -> impl RouterDef<MemoryBroker, Repository> {
    Router::<MemoryBroker>::new()
        .include(
            subscriber(MemorySource::new("orders"), Confirm)
                .reply()
                .to("confirmations")
                .describe("Confirms an order and replies on `confirmations`.")
                .build(),
        )
        .out_reply(Publish)
        .build()
}
// --8<-- [end:descriptor]

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders-service", "0.1.0"))
        .on_startup(async move |()| Repository::open().await)
        .with_broker(MemoryBroker::new(), |b| b.include_router(confirm_route()))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    app().run().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{MAX_QUANTITY, Order, app};

    // What `#[derive(Outgoing)]` writes: the test publishes the order as its producer would.
    impl OutgoingDestination for Order {
        type Form = CallerName;
    }

    impl MessageHeaders for Order {
        type Contract = NoHeaders;
    }

    #[tokio::test]
    async fn an_order_over_the_limit_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order {
                id: 7,
                customer: "ada".to_owned(),
                item: "widget".to_owned(),
                quantity: MAX_QUANTITY + 1,
            })
            .to("orders")
            .publish()
            .await?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }
}
