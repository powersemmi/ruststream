//! Stand-ins on the build without `alloc`: the service sends a request that a stand-in responds to,
//! and a stand-in mounts a handler, under an allocator that fails the framework's own allocations.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::time::Duration;

use assert_no_alloc::AllocDisabler;
use embassy_time::Timer;
use futures::executor::block_on;
use ruststream::memory::local::{
    LocalMemoryBroker, LocalMemoryBus, LocalMemoryPublish, LocalMemorySource,
};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, MaybeSendSync, Mounts, Out};
use ruststream::testing::embedded::{StandIns, TestApp};
use ruststream::{Headers, OutSlot, Outgoing, Publisher, subscriber};
use serde::{Deserialize, Serialize};

/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;

static RESPONDING: LocalMemoryBus<4> = LocalMemoryBus::new();
static UNADDRESSED: LocalMemoryBus<4> = LocalMemoryBus::new();
static OVERLONG: LocalMemoryBus<4> = LocalMemoryBus::new();
static INCLUDING: LocalMemoryBus<4> = LocalMemoryBus::new();

/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// An address longer than a sent name holds.
const OVERLONG_INBOX: &str =
    "inbox.0123456789.0123456789.0123456789.0123456789.0123456789.0123456789";

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u8,
}

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders.accepted")]
struct Accepted {
    id: u8,
}

/// Where a request wants its response, as the headers a requester sends.
#[derive(Serialize)]
struct Address {
    #[serde(rename = "reply-to")]
    reply_to: &'static str,
    #[serde(rename = "correlation-id")]
    correlation_id: &'static str,
}

/// A request with its address.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "quotes.request", headers = Address, response = Quote)]
struct AddressedRequest {
    id: u8,
}

/// The same request without its address, as the stand-in reads it.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u8,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Quote {
    price: u16,
}

#[derive(OutSlot)]
#[publishes(AddressedRequest)]
struct Pricing;

/// Asks another service for a quote, the response to come back to the inbox.
#[subscriber(LocalMemorySource::new("orders"))]
async fn price(order: &Order, Out(pricing): Out<impl Publisher, Pricing>) -> HandlerOutcome {
    let address = Address {
        reply_to: "inbox.7",
        correlation_id: "42",
    };
    let sent = pricing
        .message(&AddressedRequest { id: order.id })
        .with_headers(&address)
        .publish()
        .await;
    match sent {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber(LocalMemorySource::new("inbox.7"))]
async fn on_quote(quote: &Quote) -> HandlerOutcome {
    if quote.price == 40 {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[subscriber(LocalMemorySource::new(OVERLONG_INBOX))]
async fn on_overlong_quote(_quote: &Quote) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Holds the order for a second before it is done.
#[subscriber(LocalMemorySource::new("orders.accepted"))]
async fn ship(_order: &Accepted) -> HandlerOutcome {
    Timer::after_secs(1).await;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(price)
            .out(Pricing, LocalMemoryPublish)
            .include(on_quote)
            .include(on_overlong_quote)
    })
}

fn pricing_service<State: MaybeSendSync + 'static>(bus: &mut StandIns<State>) {
    bus.broker::<Bus>()
        .respond("quotes.request", |request: &QuoteRequest| Quote {
            price: u16::from(request.id) * 10,
        });
}

#[test]
fn a_stand_in_responds_to_the_services_request_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new(&RESPONDING)), pricing_service).await?;
        tb.broker::<Bus>()
            .message(&Order { id: 4 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("quotes.request")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<Bus>()
            .subscriber("inbox.7")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_request_that_names_no_address_gets_no_response_without_allocation()
-> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new(&UNADDRESSED)), pricing_service).await?;
        tb.broker::<Bus>()
            .message(&QuoteRequest { id: 4 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("quotes.request")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<Bus>().subscriber("inbox.7").assert_not_called();
        // The name a response holds before it is addressed: nothing goes there either.
        tb.broker::<Bus>()
            .published::<Quote>("")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn an_address_longer_than_a_sent_name_counts_as_none() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new(&OVERLONG)), pricing_service).await?;
        // A field of a header struct holds no more than a sent name, a header map does.
        let mut address = Headers::new();
        address.insert("reply-to", OVERLONG_INBOX)?;
        tb.broker::<Bus>()
            .message(&QuoteRequest { id: 4 })
            .with_headers(address)
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("quotes.request")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<Bus>()
            .subscriber(OVERLONG_INBOX)
            .assert_not_called();
        tb.broker::<Bus>()
            .published::<Quote>("")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn an_included_handler_runs_without_allocation() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new(&INCLUDING)), |stand_ins| {
            stand_ins.broker::<Bus>().include(ship);
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Accepted { id: 4 })
            .publish()
            .await?;
        tb.broker::<Bus>()
            .subscriber("orders.accepted")
            .assert_not_called();

        tb.advance(Duration::from_secs(1)).await?;
        tb.broker::<Bus>()
            .subscriber("orders.accepted")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}
