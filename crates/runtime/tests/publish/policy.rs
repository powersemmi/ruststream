//! The publish-policy seam: a policy is pure declaration, pairing against a connected broker is
//! the only way to a live publisher.

use crate::common;

use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::runtime::RequestError;
use ruststream::testing::expect_published;
use serde::Serialize;

use common::{Receipt, Wire};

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
