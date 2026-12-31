//! What a handler's `Out` slot answers about headers is the answer of the publisher mounted on it.

use crate::common;

use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::Order;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};
use ruststream::runtime::{Outgoing, PublishContext, SlotContext, for_batch};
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

/// [`ByName`], counting how often it is asked about an envelope.
#[derive(Clone)]
struct Counting {
    inner: ByName,
    asked: Arc<AtomicUsize>,
}

impl Publisher for Counting {
    type Payload = <ByName as Publisher>::Payload;
    type Error = <ByName as Publisher>::Error;
    type Options = <ByName as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.inner.send(msg, options, by).await
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.asked.fetch_add(1, Ordering::Relaxed);
        self.inner.carries_headers(destination)
    }
}

struct CountingPolicy(Arc<AtomicUsize>);

impl PublishPolicy<ConnectedMemoryBroker> for CountingPolicy {
    type Live = Counting;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(Counting {
            inner: ByName(connected.publisher()),
            asked: self.0,
        }))
    }
}

/// Writes a header without looking at the envelope.
#[derive(Clone)]
struct Tagged;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Tagged {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("x-tagged", "yes");
    }
}

#[subscriber("envelope.plain", reply("envelope.plain.out"))]
async fn plain(order: &Order) -> Order {
    order.clone()
}

#[subscriber("envelope.tagged", reply("envelope.tagged.out"))]
async fn tagged(order: &Order) -> Order {
    order.clone()
}

#[subscriber("envelope.batch", reply("envelope.batch.out"))]
async fn batch(orders: &[Order]) -> Vec<Order> {
    orders.to_vec()
}

#[subscriber("envelope.batch.tagged", reply("envelope.batch.tagged.out"))]
async fn batch_tagged(orders: &[Order]) -> Vec<Order> {
    orders.to_vec()
}

/// The typed headers a reply returns beside its body.
#[derive(Serialize)]
struct Meta {
    order_id: u32,
}

#[subscriber("envelope.pair", reply("envelope.pair.out"))]
async fn pair(order: &Order) -> Message<Meta, Order> {
    Message::new(Meta { order_id: order.id }, order.clone())
}

#[subscriber("envelope.pair.tagged", reply("envelope.pair.tagged.out"))]
async fn pair_tagged(order: &Order) -> Message<Meta, Order> {
    Message::new(Meta { order_id: order.id }, order.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_no_transform_reads_the_envelope_of_asks_nothing_per_message() {
    let asked = Arc::new(AtomicUsize::new(0));
    let app = RustStream::new(AppInfo::new("reply-envelope", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(plain)
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .include(tagged)
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .transform(Tagged)
                .include(batch.batch(nonzero!(8)))
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .include(batch_tagged.batch(nonzero!(8)))
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .batch_transform(for_batch(Tagged))
                .include(pair)
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .include(pair_tagged)
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .transform(Tagged)
        },
    );
    let tb = TestApp::start(app).await.expect("startup failed");
    let at_startup = asked.load(Ordering::Relaxed);

    for name in [
        "envelope.plain",
        "envelope.tagged",
        "envelope.batch",
        "envelope.batch.tagged",
        "envelope.pair",
        "envelope.pair.tagged",
    ] {
        tb.message(&Order { id: 1 })
            .to(name)
            .publish()
            .await
            .expect("publish");
        tb.broker::<MemoryBroker>()
            .published::<Order>(&format!("{name}.out"))
            .assert_called_once();
    }

    assert_eq!(
        asked.load(Ordering::Relaxed),
        at_startup,
        "no reply asks about an envelope",
    );
}

/// Writes down what the view answers about the reply's envelope.
#[derive(Clone)]
struct Reports;

impl<C, Options> PublishTransform<ForReply<C>, Options> for Reports {
    type Destination = Reads;

    fn reads_envelope(&self) -> bool {
        true
    }

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        let answer = if cx.carries_headers() { "yes" } else { "no" };
        out.headers_mut().insert("x-envelope", answer);
    }
}

#[subscriber("envelope.read", reply("bare.envelope.read"))]
async fn read(order: &Order) -> Order {
    order.clone()
}

#[subscriber("envelope.batch.read", reply("bare.envelope.batch.read"))]
async fn batch_read(orders: &[Order]) -> Vec<Order> {
    orders.to_vec()
}

#[subscriber("envelope.pair.read", reply("bare.envelope.pair.read"))]
async fn pair_read(order: &Order) -> Message<Meta, Order> {
    Message::new(Meta { order_id: order.id }, order.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transform_that_reads_the_envelope_gets_the_publishers_answer() {
    let asked = Arc::new(AtomicUsize::new(0));
    let app = RustStream::new(AppInfo::new("reply-envelope", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(read)
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .transform(Tagged)
                .transform(Reports)
                .include(batch_read.batch(nonzero!(8)))
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .batch_transform(for_batch(Reports))
                .batch_transform(for_batch(Tagged))
                .include(pair_read)
                .out_reply(CountingPolicy(Arc::clone(&asked)))
                .transform(Reports)
        },
    );
    let tb = TestApp::start(app).await.expect("startup failed");

    for name in ["envelope.read", "envelope.batch.read", "envelope.pair.read"] {
        tb.message(&Order { id: 1 })
            .to(name)
            .publish()
            .await
            .expect("publish");
        let replies = tb
            .broker::<MemoryBroker>()
            .published::<Order>(&format!("bare.{name}"))
            .assert_called_once();
        assert_eq!(
            replies.messages()[0].headers().get_str("x-envelope"),
            Some("no"),
            "{name}: the name has no headers",
        );
    }
}
