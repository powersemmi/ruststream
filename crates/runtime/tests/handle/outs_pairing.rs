//! A publisher the broker refuses to pair at startup: the error says which position asked for it,
//! and the broker's own error is in the `source()` chain.

use std::error::Error;
use std::future::ready;
use std::iter::successors;
use std::marker::PhantomData;

use crate::common;

use common::Event;

use ruststream::PairError;
use ruststream::memory::ConnectedMemoryBroker;
use ruststream::memory::prelude::*;
use ruststream::testing::{TestApp, TestError};

/// The broker's own error, the type a service looks for in a failed start.
#[derive(Debug, thiserror::Error)]
#[error("the broker refuses the publisher")]
struct Refused;

/// `Policy`, against a broker that refuses it.
#[derive(Clone, Copy, Default)]
struct Refusing<Policy>(PhantomData<Policy>);

impl<Policy> PublishPolicy<ConnectedMemoryBroker> for Refusing<Policy>
where
    Policy: PublishPolicy<ConnectedMemoryBroker>,
{
    type Live = Policy::Live;

    fn pair(
        self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Err(PairError::new(Refused)))
    }
}

#[derive(OutSlot)]
#[publishes(Event)]
struct First;

#[derive(OutSlot)]
#[publishes(Event)]
struct Second;

#[subscriber("pairing.plain")]
async fn plain(event: &Event, Out(first): Out<impl Publisher, First>) -> HandlerOutcome {
    let sent = first.message(event).to("pairing.out").publish().await;
    sent.map_or_else(|_| HandlerOutcome::retry(), |()| HandlerOutcome::ack())
}

#[subscriber("pairing.transactional")]
async fn transactional(
    _event: &Event,
    Out(_first): Out<impl TransactionalPublisher, First>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("pairing.batch")]
async fn batched(_events: &[Event], Out(_first): Out<impl Publisher, First>) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("pairing.two")]
async fn two(
    _event: &Event,
    Out(_first): Out<impl Publisher, First>,
    Out(_second): Out<impl Publisher, Second>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("pairing.reply", reply("pairing.replies"))]
async fn answering(event: &Event) -> Event {
    Event { id: event.id }
}

fn info() -> AppInfo {
    AppInfo::new("pairing", "0.1.0")
}

/// Every link of the chain under `error`, itself first.
fn links<'a>(error: &'a (dyn Error + 'static)) -> Vec<&'a (dyn Error + 'static)> {
    successors(Some(error), |link| (*link).source()).collect()
}

/// The broker's error is a link of the chain, and no two links print the same text; returns what
/// each link prints.
fn chain_to_refused(error: &(dyn Error + 'static)) -> Vec<String> {
    let links = links(error);
    let shown: Vec<String> = links.iter().map(ToString::to_string).collect();
    assert!(
        links.iter().any(|link| link.is::<Refused>()),
        "the broker's error is not in the chain: {shown:?}"
    );
    for (at, text) in shown.iter().enumerate() {
        assert!(!shown[at + 1..].contains(text), "printed twice: {shown:?}");
    }
    shown
}

fn slot_chain(slot: &str) -> [String; 4] {
    [
        format!(
            "subscription failed: pairing the publisher for the `{slot}` slot failed: \
             pairing a publisher failed: the broker refuses the publisher"
        ),
        format!(
            "pairing the publisher for the `{slot}` slot failed: \
             pairing a publisher failed: the broker refuses the publisher"
        ),
        "pairing a publisher failed: the broker refuses the publisher".to_owned(),
        "the broker refuses the publisher".to_owned(),
    ]
}

/// Starts two copies of one app, through the app's own start and through the harness, and
/// returns what each chain prints.
// An app that has not started is not `Send`; the test drives it on its own thread.
#[allow(clippy::future_not_send)]
async fn startup_chains(app: impl Fn() -> RustStream) -> [Vec<String>; 2] {
    let started = app()
        .start()
        .await
        .map(drop)
        .expect_err("startup must fail");
    let harness: TestError = TestApp::start(app())
        .await
        .map(drop)
        .expect_err("the harness startup must fail");
    [chain_to_refused(&started), chain_to_refused(&harness)]
}

#[tokio::test]
async fn a_slot_keeps_the_error_of_the_broker() {
    let chains = startup_chains(|| {
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(plain).out(First, Refusing::<Publish>::default())
        })
    })
    .await;

    assert_eq!(chains, [slot_chain("First"), slot_chain("First")]);
}

#[tokio::test]
async fn a_transactional_slot_keeps_the_error_of_the_broker() {
    let chains = startup_chains(|| {
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(transactional)
                .out(First, Refusing::<TransactionalPublish>::default())
        })
    })
    .await;

    assert_eq!(chains, [slot_chain("First"), slot_chain("First")]);
}

#[tokio::test]
async fn a_slot_of_a_batch_keeps_the_error_of_the_broker() {
    let chains = startup_chains(|| {
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(batched.batch(nonzero!(8)))
                .out(First, Refusing::<Publish>::default())
        })
    })
    .await;

    assert_eq!(chains, [slot_chain("First"), slot_chain("First")]);
}

#[tokio::test]
async fn the_second_of_two_slots_is_the_one_named() {
    let chains = startup_chains(|| {
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(two)
                .out(First, Publish)
                .out(Second, Refusing::<Publish>::default())
        })
    })
    .await;

    assert_eq!(chains, [slot_chain("Second"), slot_chain("Second")]);
}

// The control: what a reply publisher's chain has always carried.
#[tokio::test]
async fn a_reply_publisher_keeps_the_error_of_the_broker() {
    let chains = startup_chains(|| {
        RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
            b.include(answering)
                .out_reply(Refusing::<Publish>::default())
        })
    })
    .await;

    let reply = [
        "subscription failed: pairing a publisher failed: the broker refuses the publisher",
        "pairing a publisher failed: the broker refuses the publisher",
        "the broker refuses the publisher",
    ];
    assert_eq!(chains, [reply, reply]);
}
