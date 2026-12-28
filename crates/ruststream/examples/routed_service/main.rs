//! A production-shaped RustStream service, assembled from focused modules:
//!
//! - [`domain`] - the wire messages (each derives `JsonSchema` + `Message` for AsyncAPI), the
//!   service error type, and a shared repository.
//! - [`orders`] - a publishing handler that replies and handles transient failures, and a
//!   cancellation handler that retries.
//! - [`payments`] - a charge handler across keyed workers, and a transactional batch settler.
//! - [`observability`] - an application-wide log/timing middleware.
//! - [`routes`] - wires the handlers into two routers, each carrying the metrics consume layer.
//!
//! It exercises the runtime end to end: shared state opened in a startup hook and closed on
//! shutdown, retries (`HandlerOutcome::retry` / `retry_after`), keyed workers, a transactional
//! batch publisher, app-scope middleware, and Prometheus metrics on both the consume and publish
//! sides. `#[ruststream::app]` generates `main`, giving the service a CLI:
//!
//! ```text
//! # start the service (waits for ctrl-c; logs each delivery, dumps metrics on shutdown)
//! cargo run --example routed_service --features testing,macros,memory,json,metrics,asyncapi,logging \
//!     -- run
//!
//! # generate the AsyncAPI document for its four channels
//! cargo run --example routed_service --features testing,macros,memory,json,metrics,asyncapi,logging \
//!     -- asyncapi gen --yaml
//!
//! # run its tests
//! cargo test --example routed_service --features testing,macros,memory,json,metrics,asyncapi,logging
//! ```

mod domain;
mod observability;
mod orders;
mod payments;
mod routes;

use ruststream::diagnostics::TracingLogger;
use std::sync::Arc;
use std::time::Duration;

use ruststream::ServerSpec;
use ruststream::memory::prelude::*;
use ruststream::metrics::Metrics;

use crate::domain::{Repository, ServiceError};
use crate::observability::Observe;

/// Builds the service. The return type is `impl App`, so the composed middleware stack, the typed
/// application state, and the publish pipeline stay hidden: `Observe` wraps every handler, including
/// the router-mounted ones (it is a `BlanketLayer`), and `Repository` is the shared state
/// `on_startup` produces - none of which the caller needs to name.
#[ruststream::app]
fn app() -> impl App {
    let metrics = Metrics::new().expect("create metrics registry");
    // A second handle for the shutdown dump; `Metrics` is cheap to clone (shared registry).
    let metrics_dump = metrics.clone();

    RustStream::new(AppInfo::new("orders-service", "0.1.0"))
        .logger(TracingLogger)
        // AsyncAPI records the broker this service connects to in production.
        .server(
            "production",
            ServerSpec::new("nats://orders.internal:4222", "nats"),
        )
        // App-wide: log and time every delivery, on every channel and router.
        .layer(Observe)
        // Publish-side metric: counts the replies, retry copies and dead letters of both routers.
        // Neither has an `Out` slot, so the app's layer is enough.
        .publish_layer(metrics.publish_layer())
        // Open the shared repository before brokers connect; the produced value becomes the typed
        // app state, shared with every handler.
        .on_startup(async move |()| Repository::open().await)
        // Close the repository after brokers stop, then dump the final metrics.
        .after_shutdown(async move |repo: Arc<Repository>| {
            repo.close().await;
            match metrics_dump.export() {
                Ok(text) => tracing::info!("final metrics:\n{text}"),
                Err(e) => tracing::warn!(error = %e, "could not export metrics"),
            }
            Ok::<(), ServiceError>(())
        })
        // Bound the post-shutdown drain of in-flight handlers.
        .shutdown_timeout(Duration::from_secs(10))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(routes::orders(&metrics))
                .include_router(routes::payments(&metrics))
        })
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use crate::app;
    use crate::domain::{MAX_QUANTITY, Order};

    // The test publishes the order as its producer would, naming the channel at the call.
    impl OutgoingDestination for Order {
        type Form = CallerName;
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
