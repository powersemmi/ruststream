//! The publish-policy seam: a policy is pure declaration, pairing against a connected broker is
//! the only way to a live publisher, and pairing is functorial over the typed combinator stack.

use crate::common;

use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, RequestError};
use ruststream::testing::expect_published;
use serde::Serialize;

use common::{Order, Receipt, Wire, connected};

/// Stamps every outgoing reply, so the test can prove the transform stack survived pairing.
#[derive(Clone)]
struct Envelope;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Envelope {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("x-envelope", b"1".to_vec());
    }
}

#[tokio::test]
async fn a_bare_policy_pairs_into_a_live_publisher() {
    // What the publisher sent is read back off the log, so the broker keeps one.
    let connected = MemoryBroker::retaining(Retention::Messages(nonzero!(8)))
        .connect()
        .await
        .expect("memory connect is infallible");
    let publisher = Publish
        .pair(&connected)
        .await
        .expect("memory pairing is infallible");

    publisher
        .message(&Wire::of(b"paired"))
        .to("policy.out")
        .publish()
        .await
        .expect("publish through the paired publisher");

    let seen = expect_published(&connected, "policy.out", 1, Duration::from_secs(2)).await;
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].payload(), b"paired");
}

#[tokio::test]
async fn a_request_policy_pairs_into_a_requester() {
    let connected = MemoryBroker::new()
        .connect()
        .await
        .expect("memory connect is infallible");
    let requester = Request
        .pair(&connected)
        .await
        .expect("memory pairing is infallible");
    // No responder is subscribed; the requester must fail fast on timeout, proving it is live
    // and bound to this broker's bus.
    let without_response = requester
        .message(&Void { id: 1 })
        .timeout(Duration::from_millis(50))
        .request()
        .response()
        .await;
    assert!(
        matches!(without_response, Err(RequestError::TimedOut)),
        "{without_response:?}"
    );
}

/// A request nobody responds to.
#[derive(Serialize, Outgoing)]
#[outgoing(name = "policy.void", response = Receipt)]
struct Void {
    id: u64,
}

#[subscriber("policy.requests", reply("policy.replies"))]
async fn respond(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

/// The reply wiring the chain builds keeps the codec and the transform through the pairing: the
/// live leaf publishes with what the mount site named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_wiring_keeps_its_transform_through_the_pairing() {
    // The reply is read back off the log, so the broker keeps one.
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(8)));
    let publisher = broker.publisher();
    let live = connected(&broker).await;

    // The registration carries the wiring the chain built, and the runtime pairs it at startup.
    let app = RustStream::new(AppInfo::new("policy", "0.1.0")).with_broker(broker, |b| {
        b.include(respond).out(Reply, Publish).transform(Envelope)
    });
    let running = app.start().await.expect("startup failed");

    publisher
        .message(&Order { id: 7 })
        .to("policy.requests")
        .publish()
        .await
        .expect("publish request");

    let seen = expect_published(&live, "policy.replies", 1, Duration::from_secs(2)).await;
    assert_eq!(seen.len(), 1, "the reply must be published");
    assert_eq!(
        seen[0].headers().get("x-envelope"),
        Some(b"1".as_slice()),
        "the transform stack must survive pairing",
    );

    running.shutdown().await.expect("graceful shutdown failed");
}
