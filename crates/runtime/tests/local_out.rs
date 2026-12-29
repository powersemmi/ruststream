//! A definition with an `Out` slot on a router of the local family, opened against the local
//! in-memory broker and run in one future: the body publishes through the slot from a future
//! that is not `Send`.

#![cfg(feature = "json")]
// The run holds the bus's `!Send` subscriber on purpose: that is the family under test.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::iter::successors;
use std::sync::Arc;

use crate::local_run::run_one;
use ruststream_core::{
    Broker, CallerName, MessageHeaders, NoHeaders, OutgoingDestination, PairError, PublishPolicy,
    Publisher,
};
use ruststream_memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource,
};
use ruststream_runtime::{
    Context, ContextKind, Deserialized, Handle, HandlerOutcome, Input, OpenRoutes, OutEntry,
    OutSlot, Outgoing, Outs, PublishTransform, PublishedThrough, Reads, Router, ScopeDelivery,
    SoloDeserialized, subscriber,
};
use serde::Serialize;

/// An order as its bytes, viewed in place: the decoded-input lane waits on the local message
/// contract, a constructed one reads the payload itself.
struct Order<'a>(&'a [u8]);

impl Deserialized for Order<'_> {
    type Output<'a> = Order<'a>;
    type Error = Infallible;

    fn from_payload(payload: &[u8]) -> Result<Order<'_>, Infallible> {
        Ok(Order(payload))
    }
}

impl Input for Order<'_> {
    type Axis = SoloDeserialized<Order<'static>>;
}

#[derive(Serialize)]
struct Audited {
    id: u64,
}

impl OutgoingDestination for Audited {
    type Form = CallerName;
}

impl MessageHeaders for Audited {
    type Contract = NoHeaders;
}

/// The slot the body publishes its audit trail through.
struct Audit;

impl OutSlot for Audit {
    const NAME: &'static str = "Audit";
    type Destination = Reads;
}

impl PublishedThrough<Audit> for Audited {}

/// Audits every order through its slot, holding a value across the publish.
struct Mirror;

impl<A> Handle<Order<'_>, (), Outs<(A,)>> for Mirror
where
    A: OutEntry<Audit, Wire: Publisher>,
{
    async fn handle(
        &self,
        order: &Order<'_>,
        outs: &Outs<(A,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let held = Arc::new(order.0.len() as u64);
        let sent = outs
            .get(Audit)
            .message(&Audited { id: *held })
            .to("audit")
            .publish()
            .await;
        sent.map_err(|_| HandlerOutcome::retry())?;
        drop(held);
        Ok(())
    }
}

/// A slot transform: stamps every message leaving the slot with the header `stamped`.
#[derive(Clone)]
struct Stamp;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Stamp {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("stamped", "yes");
    }
}

#[tokio::test]
async fn a_body_publishes_through_its_slot_to_a_local_broker() {
    let connected = LocalMemoryBroker::<4>::new()
        .connect()
        .await
        .expect("the bus connects");
    let opened = Router::<LocalMemoryBroker<4>, _, _, _, _>::local()
        .include(subscriber(LocalMemorySource::new("orders"), Mirror).build())
        .out(Audit, LocalMemoryPublish)
        .build()
        .open(&connected, &ScopeDelivery::new())
        .await
        .expect("the route opens");

    let audited = run_one(&connected, opened, "orders", b"seven", "audit").await;

    assert_eq!(audited.payload, br#"{"id":5}"#);
    assert_eq!(audited.detached, 0, "work detached by the delivery");
}

#[tokio::test]
async fn a_slot_transform_stamps_what_the_body_publishes_through_a_local_chain() {
    let connected = LocalMemoryBroker::<4>::new()
        .connect()
        .await
        .expect("the bus connects");
    let opened = Router::<LocalMemoryBroker<4>, _, _, _, _>::local()
        .include(subscriber(LocalMemorySource::new("orders"), Mirror).build())
        .out(Audit, LocalMemoryPublish)
        .transform(Stamp)
        .build()
        .open(&connected, &ScopeDelivery::new())
        .await
        .expect("the route opens");

    let audited = run_one(&connected, opened, "orders", b"seven", "audit").await;

    assert_eq!(audited.payload, br#"{"id":5}"#);
    assert_eq!(
        audited.headers.get_str("stamped"),
        Some("yes"),
        "the slot transform's header"
    );
    assert_eq!(audited.detached, 0, "work detached by the delivery");
}

/// The broker's own error, the type a service looks for in a failed start.
#[derive(Debug, thiserror::Error)]
#[error("the broker refuses the publisher")]
struct Refused;

/// The local publisher's policy, against a broker that refuses it.
struct RefusingLocal;

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for RefusingLocal {
    type Live = <LocalMemoryPublish as PublishPolicy<ConnectedLocalMemoryBroker<4>>>::Live;

    fn pair(
        self,
        _connected: &ConnectedLocalMemoryBroker<4>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Err(PairError::new(Refused)))
    }
}

#[tokio::test]
async fn a_slot_of_a_local_chain_keeps_the_error_of_the_broker() {
    let connected = LocalMemoryBroker::<4>::new()
        .connect()
        .await
        .expect("the bus connects");

    let failed = Router::<LocalMemoryBroker<4>, _, _, _, _>::local()
        .include(subscriber(LocalMemorySource::new("orders"), Mirror).build())
        .out(Audit, RefusingLocal)
        .build()
        .open(&connected, &ScopeDelivery::new())
        .await
        .map(drop)
        .expect_err("the route must not open");

    let first: &(dyn Error + 'static) = &*failed;
    let links: Vec<_> = successors(Some(first), |link| (*link).source()).collect();
    assert!(links.iter().any(|link| link.is::<Refused>()), "{links:?}");
    assert_eq!(
        links.iter().map(ToString::to_string).collect::<Vec<_>>(),
        [
            "pairing the publisher for the `Audit` slot failed: \
             pairing a publisher failed: the broker refuses the publisher",
            "pairing a publisher failed: the broker refuses the publisher",
            "the broker refuses the publisher",
        ]
    );
}
