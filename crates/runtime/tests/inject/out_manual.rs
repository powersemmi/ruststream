//! The macro-free counterpart of `inject/out.rs`: a handler that receives a live
//! publisher as an injected parameter, written out as a definition.
//!
//! An injected publisher reaches the body through the arena: the `Handle` impl names one entry
//! per marker, and the publisher type stays generic behind `OutEntry`, so the attachment at the
//! include site decides it with nothing erased.

use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

/// What crosses the two brokers. Declared here rather than taken from `common`, whose own
/// declaration rides the `Outgoing` derive: the point of this file is that the publish side
/// stands with the attribute off.
#[derive(Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
struct Event {
    id: u64,
}

// The `Outgoing` derive by hand: no declared name, so each call site names its destination.
impl OutgoingDestination for Event {
    type Form = CallerName;
}

impl MessageHeaders for Event {
    type Contract = NoHeaders;
}

/// The handler body over its injected publisher. The slot's publisher type is a parameter of the
/// impl, so the definition stays a zero-sized value the mount site builds for free.
struct Crossing;

impl<Egress> Handle<Event, (), Outs<(Egress,)>> for Crossing
where
    Egress: OutEntry<DefaultSlot, Wire: Publisher>,
{
    async fn handle(
        &self,
        event: &Event,
        outs: &Outs<(Egress,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        if outs
            .get(DefaultSlot)
            .message(event)
            .to("out.other")
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// The cross-broker case: the handler consumes one broker and its injected publisher targets
/// another, through a token minted by the target broker's scope.
#[tokio::test]
async fn a_bound_token_injects_a_foreign_brokers_publisher() {
    let ingress = MemoryBroker::new();
    let other = MemoryBroker::new().bindable();

    // --8<-- [start:cross_broker]
    let to_other = other.bind(Publish);
    let app = RustStream::new(AppInfo::new("cross", "0.1.0"))
        // The target broker may mount its own handlers here.
        .with_broker_labeled("other", other, |b| b)
        .with_broker_labeled("ingress", ingress, |b| {
            b.include(subscriber("out.crossing", Crossing).build())
                .out(DefaultSlot, to_other)
        });
    // --8<-- [end:cross_broker]
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.broker_named("ingress")
        .message(&Event { id: 9 })
        .to("out.crossing")
        .publish()
        .await
        .expect("publish");

    tb.broker_named("other")
        .published::<Event>("out.other")
        .assert_called_once()
        .with(&Event { id: 9 });
}
