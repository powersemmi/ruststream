//! Stand-ins on a device service: subscriptions the test mounts on the app's brokers to respond in
//! place of other services.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]

use std::cell::Cell;
use std::error::Error;
use std::future::ready;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use embassy_futures::block_on;
use embassy_time::Timer;
use ruststream::memory::local::prelude::{
    Broker, ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryError, LocalMemoryPublish,
    LocalMemoryPublisher, LocalMemorySource, LocalMemorySubscriber, Publisher,
};
use ruststream::runtime::{
    EmbeddedApp, HandlerOutcome, IntoSource, MaybeSendSync, MountSteps, Mounts, Out, PublishError,
    PublishExt, RETRY_COUNT_HEADER, Scope,
};
use ruststream::testing::TestError;
use ruststream::testing::embedded::{StandIns, TestApp};
use ruststream::{BrokerMoves, OutSlot, Outgoing, SubscriptionSource, subscriber};
use serde::{Deserialize, Serialize};

type Bus = LocalMemoryBroker<4>;

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u8,
}

/// The address a request carries.
#[derive(Serialize)]
struct Address {
    #[serde(rename = "reply-to")]
    reply_to: &'static str,
    #[serde(rename = "correlation-id")]
    correlation_id: &'static str,
}

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "quotes.request", headers = Address, response = Quote)]
struct AddressedRequest {
    id: u8,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u8,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Quote {
    price: u16,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders.accepted")]
struct Accepted {
    id: u8,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders.billed")]
struct Billed {
    id: u8,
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

#[ruststream::app(runtime = embassy)]
fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(price)
            .out(Pricing, LocalMemoryPublish)
            .include(on_quote)
    })
}

fn pricing_service<State: MaybeSendSync + 'static>(bus: &mut StandIns<State>) {
    bus.broker::<Bus>()
        .respond("quotes.request", |request: &QuoteRequest| Quote {
            price: u16::from(request.id) * 10,
        });
}

/// The bus, and a publisher on it: whether it may still publish tells whether the bus was shut
/// down.
async fn bus_and_sensor() -> Result<(Bus, LocalMemoryPublisher<4>), LocalMemoryError> {
    let bus = Bus::new();
    let sensor = bus.clone().connect().await?.publisher();
    Ok((bus, sensor))
}

async fn bus_is_shut_down(sensor: &LocalMemoryPublisher<4>) -> bool {
    matches!(
        sensor.message(&Order { id: 0 }).publish().await,
        Err(PublishError::Publish {
            source: LocalMemoryError::ShutDown,
            ..
        })
    )
}

#[test]
fn a_stand_in_responds_to_the_services_request() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new()), pricing_service).await?;
        tb.broker::<Bus>()
            .message(&Order { id: 4 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("quotes.request")
            .assert_called_once()
            .with(&QuoteRequest { id: 4 })
            .settled(HandlerOutcome::ack());
        tb.broker::<Bus>()
            .subscriber("inbox.7")
            .assert_called_once()
            .with(&Quote { price: 40 })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_request_that_names_no_address_is_acknowledged_without_a_response() -> Result<(), Box<dyn Error>>
{
    block_on(async {
        let tb = TestApp::with(app(Bus::new()), pricing_service).await?;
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
fn a_stand_in_is_open_before_the_after_startup_hooks_run() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let (bus, sensor) = bus_and_sensor().await?;
        let app = EmbeddedApp::new()
            .with_broker(bus, |b| b)
            .after_startup(async move |_state| sensor.message(&Order { id: 7 }).publish().await);
        let tb = TestApp::with(app, |stand_ins| {
            stand_ins
                .broker::<Bus>()
                .receive("orders", |_: &Order| HandlerOutcome::ack());
        })
        .await?;

        tb.broker::<Bus>().subscriber("orders").assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_failed_after_startup_hook_shuts_the_bus_down_under_a_stand_in() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let (bus, sensor) = bus_and_sensor().await?;
        let app = EmbeddedApp::new()
            .with_broker(bus, |b| b)
            .after_startup(async |_state| Err::<(), _>(io::Error::other("the hook gives up")));
        let started = TestApp::with(app, |stand_ins| {
            stand_ins
                .broker::<Bus>()
                .receive("orders", |_: &Order| HandlerOutcome::ack());
        })
        .await;

        let err = started.expect_err("the hook failed");
        assert!(matches!(err, TestError::Startup(_)), "{err:?}");
        assert!(bus_is_shut_down(&sensor).await);
        Ok(())
    })
}

/// Holds the order for a second before it is done.
#[subscriber(LocalMemorySource::new("orders.accepted"))]
async fn ship(_order: &Accepted) -> HandlerOutcome {
    Timer::after_secs(1).await;
    HandlerOutcome::ack()
}

#[test]
fn an_included_handler_waits_until_the_clock_is_advanced() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new()), |stand_ins| {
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
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}

#[subscriber(LocalMemorySource::new("orders.accepted"), reply)]
async fn bill(order: &Accepted) -> Billed {
    Billed { id: order.id }
}

#[test]
fn an_included_chain_publishes_through_what_it_binds() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new()), |stand_ins| {
            stand_ins
                .broker::<Bus>()
                .include(
                    Scope::<Bus>::local()
                        .include(bill)
                        .out_reply(LocalMemoryPublish),
                )
                .receive("orders.billed", |_: &Billed| HandlerOutcome::ack());
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Accepted { id: 4 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("orders.billed")
            .assert_called_once()
            .with(&Billed { id: 4 });
        tb.shutdown().await?;
        Ok(())
    })
}

struct Limit(u8);

#[subscriber(LocalMemorySource::new("orders.accepted"))]
async fn check_limit(order: &Accepted, ctx: &mut Context<'_, (), Limit>) -> HandlerOutcome {
    if order.id < ctx.state().0 {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[test]
fn a_stand_in_reads_the_apps_state() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let app = EmbeddedApp::new()
            .with_state(Limit(5))
            .with_broker(Bus::new(), |b| b);
        let tb = TestApp::with(app, |stand_ins| {
            stand_ins.broker::<Bus>().include(check_limit);
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Accepted { id: 9 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("orders.accepted")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_shutdown_stops_the_stand_ins_and_shuts_the_bus_down() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let (bus, sensor) = bus_and_sensor().await?;
        let tb = TestApp::with(app(bus), pricing_service).await?;
        assert!(!bus_is_shut_down(&sensor).await);
        tb.shutdown().await?;

        assert!(bus_is_shut_down(&sensor).await);
        Ok(())
    })
}

/// Starts an app that records its hooks, and says what the stand-ins the test asks for fail with.
fn refused<Stand>(brokers: usize, stand_ins: Stand) -> (TestError, bool)
where
    Stand: FnOnce(&mut StandIns<()>),
{
    let started = Rc::new(Cell::new(false));
    let hook = Rc::clone(&started);
    let err = block_on(async move {
        if brokers == 1 {
            let app = EmbeddedApp::new()
                .with_broker(Bus::new(), |b| b)
                .after_startup(async move |_state| {
                    hook.set(true);
                    Ok::<(), io::Error>(())
                });
            TestApp::with(app, stand_ins).await.err()
        } else {
            let app = EmbeddedApp::new()
                .with_broker(Bus::new(), |b| b)
                .with_broker(Bus::new(), |b| b)
                .after_startup(async move |_state| {
                    hook.set(true);
                    Ok::<(), io::Error>(())
                });
            TestApp::with(app, stand_ins).await.err()
        }
    })
    .expect("the stand-ins fail the start");
    (err, started.get())
}

#[test]
fn a_stand_in_on_a_broker_the_app_does_not_have_fails_the_start() {
    let (err, started) = refused(1, |stand_ins| {
        stand_ins.broker::<LocalMemoryBroker<8>>();
    });
    assert!(
        matches!(&err, TestError::StandInBroker { broker, count: 0 } if broker.contains('8')),
        "{err:?}"
    );
    assert!(!started, "nothing of the app starts");
}

#[test]
fn a_stand_in_on_a_broker_registered_twice_fails_the_start() {
    let (err, started) = refused(2, |stand_ins| {
        stand_ins
            .broker::<Bus>()
            .receive("orders", |_: &Order| HandlerOutcome::ack());
    });
    assert!(
        matches!(err, TestError::StandInBroker { count: 2, .. }),
        "{err:?}"
    );
    assert!(!started, "nothing of the app starts");
}

/// A subscription the broker refuses.
#[derive(Clone)]
struct RefusedSource;

impl SubscriptionSource<ConnectedLocalMemoryBroker<4>> for RefusedSource {
    type Subscriber = LocalMemorySubscriber<4>;
    type Copies = BrokerMoves;

    fn name(&self) -> &'static str {
        "refused"
    }

    fn subscribe(
        self,
        _connected: &ConnectedLocalMemoryBroker<4>,
    ) -> impl Future<Output = Result<LocalMemorySubscriber<4>, LocalMemoryError>> {
        ready(Err(LocalMemoryError::ShutDown))
    }
}

impl IntoSource for RefusedSource {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

#[test]
fn a_refused_stand_in_fails_the_start_and_shuts_the_bus_down() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let (bus, sensor) = bus_and_sensor().await?;
        let started = TestApp::with(app(bus), |stand_ins| {
            stand_ins
                .broker::<Bus>()
                .receive(RefusedSource, |_: &Order| HandlerOutcome::ack());
        })
        .await;

        let err = started.expect_err("the broker refused the stand-in");
        assert!(matches!(err, TestError::Subscribe(_)), "{err:?}");
        assert!(bus_is_shut_down(&sensor).await);
        Ok(())
    })
}

/// How long a stand-in asks its first delivery to wait.
const LATER: Duration = Duration::from_secs(1);

/// Asks for a retry later on a first delivery, and acknowledges the copy that carries its retry
/// count.
#[subscriber(LocalMemorySource::new("audit"))]
async fn audit_later(quote: &Quote, ctx: &mut Context<'_>) -> HandlerOutcome {
    let _ = quote.price;
    match ctx.headers().get_str(RETRY_COUNT_HEADER) {
        Some("1") => HandlerOutcome::ack(),
        _ => HandlerOutcome::retry_after(LATER),
    }
}

#[test]
fn a_stand_in_asks_for_a_retry_later() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::with(app(Bus::new()), |stand_ins| {
            stand_ins.broker::<Bus>().include(
                Scope::<Bus>::local()
                    .include(audit_later)
                    .retry_capacity::<1>(),
            );
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Quote { price: 1 })
            .to("audit")
            .publish()
            .await?;
        tb.broker::<Bus>()
            .subscriber("audit")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(LATER));

        tb.advance(LATER).await?;
        tb.broker::<Bus>()
            .subscriber("audit")
            .assert_called(2)
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}
