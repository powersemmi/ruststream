//! Stand-ins on a broker chosen by the label it was registered under, where the app has several of
//! one type.

use std::convert::Infallible;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use ruststream::memory::prelude::*;
use ruststream::runtime::RequestError;
use ruststream::testing::{TestApp, TestError};
use serde::{Deserialize, Serialize};

use super::stand_ins::Ledger;

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Quote {
    price: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "audit.orders")]
struct Audited {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

/// Accepts an order once another service has quoted it.
#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    pricing
        .message(&QuoteRequest { id: order.id })
        .request()
        .response()
        .await
        .map_or_else(
            |_: RequestError<_>| HandlerOutcome::drop(),
            |_: Quote| HandlerOutcome::ack(),
        )
}

/// Two brokers of one type. The one the stand-ins name is registered second.
fn regions() -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker_labeled("us", MemoryBroker::new(), |b| b)
        .with_broker_labeled("eu", MemoryBroker::new(), |b| {
            b.include(price).out(Pricing, Request)
        })
}

/// The body both modes run: the stand-in on `eu` takes what arrives on `eu` alone.
async fn the_stand_in_is_on_eu(tb: &TestApp<()>) -> Result<(), Box<dyn Error>> {
    tb.broker_named("us")
        .message(&Audited { id: 1 })
        .publish()
        .await?;
    tb.broker_named("eu")
        .message(&Audited { id: 2 })
        .publish()
        .await?;

    tb.broker_named("eu")
        .subscriber("audit.orders")
        .assert_called_once()
        .with(&Audited { id: 2 });
    tb.broker_named("us")
        .subscriber("audit.orders")
        .assert_called(0);
    Ok(())
}

#[tokio::test]
async fn a_stand_in_on_a_label_takes_the_messages_of_that_broker() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(regions(), |t| {
        t.broker_named::<MemoryBroker>("eu")
            .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
    })
    .await?;
    the_stand_in_is_on_eu(&tb).await?;
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_stand_in_on_a_label_takes_the_messages_of_that_broker() -> Result<(), Box<dyn Error>>
{
    let tb = TestApp::with_live(regions(), |t| {
        t.broker_named::<MemoryBroker>("eu")
            .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
    })
    .await?;
    the_stand_in_is_on_eu(&tb).await?;
    tb.shutdown().await?;
    Ok(())
}

// On a paused clock a request that gets no response times out at once.
#[tokio::test(start_paused = true)]
async fn a_request_gets_the_response_of_the_stand_in_on_its_broker() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(regions(), |t| {
        t.broker_named::<MemoryBroker>("eu")
            .respond("quotes.request", |request: &QuoteRequest| Quote {
                price: request.id * 10,
            });
    })
    .await?;
    tb.broker_named("eu")
        .message(&Order { id: 4 })
        .publish()
        .await?;

    tb.broker_named("eu")
        .subscriber("quotes.request")
        .assert_called_once()
        .with(&QuoteRequest { id: 4 });
    tb.broker_named("eu")
        .subscriber("orders")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_label_names_the_only_broker_of_its_type() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker_labeled(
        "eu",
        MemoryBroker::new(),
        |b| b,
    );
    let tb = TestApp::with(app, |t| {
        t.broker_named::<MemoryBroker>("eu")
            .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
    })
    .await?;
    tb.broker::<MemoryBroker>()
        .message(&Audited { id: 1 })
        .publish()
        .await?;

    tb.broker::<MemoryBroker>()
        .subscriber("audit.orders")
        .assert_called_once()
        .with(&Audited { id: 1 });
    tb.shutdown().await?;
    Ok(())
}

/// A memory broker and a ledger, each under a label, in an app whose startup must not be reached.
fn unreachable_app(started: Arc<AtomicU32>) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| {
            started.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Infallible>(())
        })
        .with_broker_labeled("us", MemoryBroker::new(), |b| b)
        .with_broker_labeled("books", Ledger::default(), |b| b)
}

fn refusal(started: Result<TestApp<()>, TestError>) -> String {
    match started {
        Err(err @ TestError::StandInLabel { .. }) => err.to_string(),
        Err(other) => panic!("expected the stand-in's refusal, got {other}"),
        Ok(_) => panic!("expected the start to fail"),
    }
}

/// The refusals of a stand-in on `label`, from the in-process start and from the live one.
// The test awaits it on its own thread.
#[allow(clippy::future_not_send)]
async fn refusals(label: &str) -> [String; 2] {
    let started = Arc::new(AtomicU32::new(0));
    let in_process = TestApp::with(unreachable_app(Arc::clone(&started)), |t| {
        t.broker_named::<MemoryBroker>(label)
            .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
    })
    .await;
    let in_process = refusal(in_process);
    let live = TestApp::with_live(unreachable_app(Arc::clone(&started)), |t| {
        t.broker_named::<MemoryBroker>(label)
            .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
    })
    .await;
    let live = refusal(live);
    assert_eq!(started.load(Ordering::SeqCst), 0, "on_startup ran");
    [in_process, live]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_names_a_label_the_app_does_not_have() {
    for message in refusals("asia").await {
        assert!(message.contains(r#"the broker "asia""#), "{message}");
        assert!(message.contains("no broker with that label"), "{message}");
        assert!(message.contains("with_broker_labeled"), "{message}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stand_in_names_the_label_of_a_broker_of_another_type() {
    for message in refusals("books").await {
        assert!(message.contains(r#"the broker "books" as "#), "{message}");
        assert!(message.contains("MemoryBroker"), "{message}");
        assert!(message.contains("Ledger"), "{message}");
        assert!(message.contains("under that label"), "{message}");
    }
}
