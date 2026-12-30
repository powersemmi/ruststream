//! The shop of `examples/guide/http.rs` without the `macros` feature. The HTTP side and the
//! outbox are plain functions, so they read the same in both forms.
//!
//! ```text
//! cargo run --example manual_guide_http --no-default-features \
//!     --features testing,memory,json,cbor,asyncapi,logging
//! cargo test --example manual_guide_http --no-default-features \
//!     --features testing,memory,json,cbor,asyncapi,logging
//! ```
//!
//! Place an order and watch the shop take it:
//!
//! ```text
//! curl -X POST http://127.0.0.1:8080/orders -H 'content-type: application/json' \
//!   -H 'x-request-id: req-1' \
//!   -d '{"id":1,"customer":"ada@example.com","lines":[{"sku":"mug","quantity":2,"price_cents":1200}]}'
//! ```

// `main` awaits the running shop on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

mod notifications;
mod observability;
mod orders;
mod payments;
mod service;
mod shipping;
mod state;

use std::collections::VecDeque;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Json, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use ruststream::codec::JsonCodec;
use ruststream::logging;
use ruststream::memory::MemoryPublisher;
use ruststream::memory::prelude::*;
use ruststream::runtime::shutdown_signal;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::time;
use tokio_util::sync::CancellationToken;

use crate::orders::{Order, RequestMeta, total_cents};
use crate::payments::Gateway;
use crate::service::shop;

// --8<-- [start:store]
/// The orders the storefront took, and the events the shop still owes the broker. With a real
/// database both writes run in one transaction; the mutex over the pair plays that role here.
#[derive(Default)]
struct Store {
    orders: Vec<Order>,
    outbox: VecDeque<(RequestMeta, Order)>,
}
// --8<-- [end:store]

// --8<-- [start:endpoint]
/// Takes an order over HTTP. The request only writes to the store, so no broker I/O can fail or
/// stall the response.
async fn place_order(
    State(store): State<Arc<Mutex<Store>>>,
    headers: HeaderMap,
    Json(order): Json<Order>,
) -> (StatusCode, &'static str) {
    let request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("unknown")
        .to_owned();
    if total_cents(&order.lines).is_none() {
        return (
            StatusCode::BAD_REQUEST,
            "the order is past the shop's bounds\n",
        );
    }
    {
        let mut store = store.lock().await;
        store.orders.push(order.clone());
        store.outbox.push_back((RequestMeta { request_id }, order));
    }
    (StatusCode::ACCEPTED, "accepted\n")
}
// --8<-- [end:endpoint]

// --8<-- [start:relay]
/// Hands the outbox to the broker, oldest event first. A row leaves the outbox only after its
/// publish succeeded, so a broker outage delays events and loses none.
async fn relay_pending(store: &Mutex<Store>, egress: &impl Publisher) {
    loop {
        let Some((meta, order)) = store.lock().await.outbox.front().cloned() else {
            return;
        };
        let sent = egress
            .message(&order)
            .with_headers(&meta)
            .with_codec(JsonCodec)
            .publish()
            .await;
        if sent.is_err() {
            // The row stays for the next round.
            return;
        }
        store.lock().await.outbox.pop_front();
    }
}

/// Runs the relay every 200 milliseconds until `stop` completes, then runs it once more.
async fn relay_outbox(
    store: Arc<Mutex<Store>>,
    egress: impl Publisher,
    stop: impl Future<Output = ()>,
) {
    let mut rounds = time::interval(Duration::from_millis(200));
    tokio::pin!(stop);
    loop {
        tokio::select! {
            biased;
            () = &mut stop => break,
            _ = rounds.tick() => relay_pending(&store, &egress).await,
        }
    }
    // The last round runs once no request writes a row any more, so it empties the outbox.
    relay_pending(&store, &egress).await;
}
// --8<-- [end:relay]

// --8<-- [start:main]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    logging::init()?;
    let broker = MemoryBroker::new().bindable();
    // A token now, a live publisher once the shop has connected the broker.
    let egress = broker.bind(Publish);
    // The shop starts first: a broker that refuses to connect stops the process before HTTP
    // takes a request.
    let running = shop(broker, Gateway::production()).start().await?;
    let egress = running.publisher(egress).await?;

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    tracing::info!("storefront on http://127.0.0.1:8080/orders");
    serve(running, egress, listener).await
}

/// Serves the storefront beside the running shop until the process is asked to stop, then drains
/// both.
async fn serve(
    running: RunningApp,
    egress: MemoryPublisher,
    listener: TcpListener,
) -> Result<(), Box<dyn Error>> {
    let store = Arc::new(Mutex::new(Store::default()));
    let stop_relay = CancellationToken::new();
    let relay = tokio::spawn(relay_outbox(
        Arc::clone(&store),
        egress,
        stop_relay.clone().cancelled_owned(),
    ));
    let router = axum::Router::new()
        .route("/orders", post(place_order))
        .with_state(store);

    // HTTP stops on Ctrl+C or SIGTERM, or when the shop stops on its own; the shop then drains.
    let stopping = running.stopping();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {
                () = shutdown_signal() => {}
                () = stopping => {}
            }
        })
        .await?;
    // HTTP has drained, so no request writes a row any more: the relay's last round hands the
    // pending rows over while the shop still runs, and only then does the shop drain.
    stop_relay.cancel();
    relay.await?;
    running.shutdown().await?;
    Ok(())
}
// --8<-- [end:main]

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::future::ready;
    #[cfg(unix)]
    use std::net::SocketAddr;
    #[cfg(unix)]
    use std::pin::pin;
    #[cfg(unix)]
    use std::process;
    #[cfg(unix)]
    use std::process::Command;
    use std::sync::Arc;
    #[cfg(unix)]
    use std::time::Duration;

    use axum::extract::{Json, State};
    use axum::http::{HeaderMap, StatusCode};
    #[cfg(unix)]
    use futures::{FutureExt, StreamExt};
    #[cfg(unix)]
    use ruststream::Subscriber;
    use ruststream::memory::prelude::*;
    #[cfg(unix)]
    use ruststream::runtime::HealthState;
    use ruststream::testing::TestApp;
    #[cfg(unix)]
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[cfg(unix)]
    use tokio::net::{TcpListener, TcpStream};
    #[cfg(unix)]
    use tokio::signal::unix;
    #[cfg(unix)]
    use tokio::signal::unix::SignalKind;
    use tokio::sync::Mutex;
    #[cfg(unix)]
    use tokio::time::timeout;

    #[cfg(unix)]
    use super::serve;
    use super::{Store, place_order, relay_outbox, relay_pending};
    use crate::orders::{Line, Order};
    use crate::payments::Gateway;
    use crate::service::{shop, test_broker};

    fn order(id: u64) -> Order {
        Order {
            id,
            customer: "ada@example.com".to_owned(),
            lines: vec![Line {
                sku: "mug".to_owned(),
                quantity: 2,
                price_cents: 1_200,
            }],
        }
    }

    async fn place(store: &Arc<Mutex<Store>>, order: Order) -> StatusCode {
        let mut headers = HeaderMap::new();
        let request_id = format!("req-{}", order.id);
        headers.insert("x-request-id", request_id.parse().expect("ascii"));
        let (status, _) = place_order(State(Arc::clone(store)), headers, Json(order)).await;
        status
    }

    async fn take(store: &Arc<Mutex<Store>>, id: u64) -> StatusCode {
        place(store, order(id)).await
    }

    #[tokio::test]
    async fn an_order_taken_over_http_reaches_the_shop() -> Result<(), Box<dyn Error>> {
        let broker = test_broker().bindable();
        let egress = broker.bind(Publish);
        let tb = TestApp::start(shop(broker, Gateway::production())).await?;
        let egress = egress.live().await?;
        let store = Arc::new(Mutex::new(Store::default()));

        assert_eq!(take(&store, 1).await, StatusCode::ACCEPTED);
        relay_pending(&store, &egress).await;
        tb.settle().await?;

        assert!(store.lock().await.outbox.is_empty());
        tb.broker::<MemoryBroker>()
            .published::<Order>("orders.placed")
            .assert_called_once()
            .with(&order(1))
            .with_header("request_id", "req-1");
        tb.broker::<MemoryBroker>()
            .subscriber("payments.requested")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        Ok(())
    }

    #[tokio::test]
    async fn an_event_the_broker_refused_stays_in_the_outbox() -> Result<(), Box<dyn Error>> {
        let broker = test_broker().bindable();
        let egress = broker.bind(Publish);
        let tb = TestApp::start(shop(broker, Gateway::production())).await?;
        let egress = egress.live().await?;
        tb.shutdown().await?;
        let store = Arc::new(Mutex::new(Store::default()));

        take(&store, 2).await;
        relay_pending(&store, &egress).await;

        let store = store.lock().await;
        assert_eq!(store.orders, [order(2)]);
        assert_eq!(store.outbox.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn an_order_past_the_bounds_is_refused() {
        let store = Arc::new(Mutex::new(Store::default()));
        // A total that does not fit in 64 bits, and a quantity that would fill millions of
        // parcels.
        for (quantity, price_cents) in [(2, 1 << 63), (u32::MAX, 0)] {
            let line = Line {
                sku: "mug".to_owned(),
                quantity,
                price_cents,
            };
            let order = Order {
                lines: vec![line],
                ..order(5)
            };
            assert_eq!(place(&store, order).await, StatusCode::BAD_REQUEST);
        }

        assert_eq!(store.lock().await.orders, []);
        assert!(store.lock().await.outbox.is_empty());
    }

    #[tokio::test]
    async fn the_relay_hands_pending_rows_over_when_it_stops() -> Result<(), Box<dyn Error>> {
        let broker = test_broker().bindable();
        let egress = broker.bind(Publish);
        let tb = TestApp::start(shop(broker, Gateway::production())).await?;
        let egress = egress.live().await?;
        let store = Arc::new(Mutex::new(Store::default()));
        take(&store, 3).await;

        // Told to stop before its first round, so only its last round can hand the row over.
        relay_outbox(Arc::clone(&store), egress, ready(())).await;
        tb.settle().await?;

        assert!(store.lock().await.outbox.is_empty());
        tb.broker::<MemoryBroker>()
            .published::<Order>("orders.placed")
            .assert_called_once()
            .with(&order(3));
        Ok(())
    }

    /// Places an order over the wire and returns the status line of the answer.
    #[cfg(unix)]
    async fn post(address: SocketAddr, order: &Order) -> Result<String, Box<dyn Error>> {
        let body = serde_json::to_string(order)?;
        let request = format!(
            "POST /orders HTTP/1.1\r\nhost: shop\r\nconnection: close\r\n\
             content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len(),
        );
        let mut connection = TcpStream::connect(address).await?;
        connection.write_all(request.as_bytes()).await?;
        let mut answer = String::new();
        connection.read_to_string(&mut answer).await?;
        Ok(answer.lines().next().unwrap_or_default().to_owned())
    }

    /// Sends `SIGTERM` to this process through the shell (the example takes no libc dependency).
    #[cfg(unix)]
    fn raise_sigterm() -> Result<(), Box<dyn Error>> {
        let status = Command::new("sh")
            .arg("-c")
            .arg(format!("kill -TERM {}", process::id()))
            .status()?;
        assert!(status.success(), "kill -TERM failed: {status:?}");
        Ok(())
    }

    // The signal reaches the whole process. This example's tests run in a process of their own,
    // and this is the only one of them that waits for a signal.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_termination_signal_drains_the_storefront_and_the_shop() -> Result<(), Box<dyn Error>>
    {
        // Replaces the default disposition, so a server that ignores the signal fails the test
        // instead of dying with it.
        let _guard = unix::signal(SignalKind::terminate())?;
        let broker = test_broker();
        let mut placed = broker.subscribe("orders.placed");
        let broker = broker.bindable();
        let egress = broker.bind(Publish);
        let running = shop(broker, Gateway::production()).start().await?;
        let egress = running.publisher(egress).await?;
        let health = running.health();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;

        // The server answers before the signal, so it is already waiting for one.
        let client = async {
            let answer = post(address, &order(4)).await?;
            raise_sigterm()?;
            Ok(answer)
        };
        let ((), answer) = timeout(Duration::from_secs(10), async {
            tokio::try_join!(serve(running, egress, listener), client)
        })
        .await
        .expect("the service ignored SIGTERM")?;

        assert_eq!(answer, "HTTP/1.1 202 Accepted");
        assert_eq!(health.state(), HealthState::Stopped);
        // The order taken right before the signal reached the broker: nothing is waited for here.
        let delivery = pin!(placed.stream())
            .next()
            .now_or_never()
            .flatten()
            .expect("the order was lost in the shutdown")?;
        assert_eq!(
            serde_json::from_slice::<Order>(delivery.payload())?,
            order(4)
        );
        Ok(())
    }
}
