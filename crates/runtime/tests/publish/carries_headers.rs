//! What a handler's `Out` slot answers about headers is the answer of the publisher mounted on it.

use crate::common;

use std::future::ready;

use common::Order;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};
use ruststream::runtime::{Outgoing, SlotContext};
use ruststream::testing::TestApp;
use ruststream::{FromFramework, OutgoingFor, PairError, PublishOutcome};
use serde::Serialize;

/// A publisher that picks the envelope by the destination's name: `bare.` names have no headers.
#[derive(Clone)]
struct ByName(MemoryPublisher);

impl Publisher for ByName {
    type Payload = <MemoryPublisher as Publisher>::Payload;
    type Error = <MemoryPublisher as Publisher>::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.0.send(msg, options, by).await
    }

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }
}

struct ByNamePolicy;

impl PublishPolicy<ConnectedMemoryBroker> for ByNamePolicy {
    type Live = ByName;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(ByName(connected.publisher())))
    }
}

/// Names the destination, which puts the slot on the named-destination publish path.
#[derive(Clone)]
struct Named;

impl<Options> PublishTransform<ForSlot, Options> for Named {
    type Destination = Names;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &SlotContext<'_>) {
        out.set_name("envelope.named");
    }
}

#[derive(Serialize, Outgoing)]
struct Answers {
    bare: bool,
    headered: bool,
}

#[derive(OutSlot)]
#[publishes(Answers)]
struct Report;

#[subscriber("envelope.orders")]
async fn ask(_order: &Order, Out(report): Out<impl Publisher, Report>) -> HandlerOutcome {
    let answers = Answers {
        bare: report.carries_headers("bare.orders"),
        headered: report.carries_headers("orders"),
    };
    match report
        .message(&answers)
        .to("envelope.answers")
        .publish()
        .await
    {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_answers_as_its_publisher_does() {
    let app = RustStream::new(AppInfo::new("out-envelope", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(ask).out(Report, ByNamePolicy)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 1 })
        .to("envelope.orders")
        .publish()
        .await
        .expect("publish");

    let sent = tb.out::<Report>().assert_called_once();
    assert_eq!(
        sent.messages()[0].payload(),
        br#"{"bare":false,"headered":true}"#
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_whose_transform_names_the_destination_answers_the_same() {
    let app = RustStream::new(AppInfo::new("out-envelope-named", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(ask).out(Report, ByNamePolicy).transform(Named)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 1 })
        .to("envelope.orders")
        .publish()
        .await
        .expect("publish");

    let sent = tb.out::<Report>().assert_called_once();
    assert_eq!(
        sent.messages()[0].payload(),
        br#"{"bare":false,"headered":true}"#
    );
}
