//! Stand-ins on the compio `TestApp`: subscriptions of the test's own that respond to and receive
//! what the service publishes.

#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use compio::runtime::Runtime;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryError, LocalMemoryPublish,
    LocalMemorySource,
};
use ruststream::runtime::compio::time::sleep;
use ruststream::runtime::compio::{AppInfo, RustStream};
use ruststream::runtime::{
    Context, Handle, HandlerOutcome, Identity, IntoSource, Out, PublishError, PublishExt, Router,
    ToRequester, subscriber,
};
use ruststream::testing::compio::{StandIns, TestApp};
use ruststream::testing::{Outcome, TestError};
use ruststream::{
    AddressedCopies, Broker, BrokerMoves, HeaderMap, InMessages, OutSlot, Outgoing, Publisher,
    RedeliveryAddress, RedeliveryAddressed, SubscriptionSource, subscriber,
};
use serde::{Deserialize, Serialize};

type Bus = LocalMemoryBroker<8>;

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
#[outgoing(name = "quotes.request")]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "announcements")]
struct Announced {
    service: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "audit.orders")]
struct Audited {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

/// The request of a quote, answered to the address the message names.
fn reply_to(address: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("reply-to", address.to_owned());
    headers
}

/// Requests a quote for every order; the response arrives at `quotes.inbox`.
#[subscriber(LocalMemorySource::new("orders"))]
async fn price(order: &Order, Out(pricing): Out<impl Publisher, Pricing>) -> HandlerOutcome {
    let sent = pricing
        .message(&QuoteRequest { id: order.id })
        .with_headers(reply_to("quotes.inbox"))
        .publish()
        .await;
    if sent.is_ok() {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::retry()
    }
}

#[subscriber(LocalMemorySource::new("quotes.inbox"))]
async fn quoted(_quote: &Quote) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn app() -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(Bus::new(), |b| {
        b.after_startup(LocalMemoryPublish, async move |publisher| {
            publisher
                .message(&Announced {
                    service: "orders".to_owned(),
                })
                .publish()
                .await
        })
        .include(price)
        .out(Pricing, LocalMemoryPublish)
        .include(quoted)
    })
}

fn quote_of(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}

#[test]
fn a_stand_in_responds_to_the_request_of_a_handler() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>().respond("quotes.request", quote_of);
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Order { id: 4 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("quotes.request")
            .assert_called_once()
            .with(&QuoteRequest { id: 4 });
        tb.broker::<Bus>()
            .subscriber("quotes.inbox")
            .assert_called_once()
            .with(&Quote { price: 40 })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_stand_in_receives_what_after_startup_publishes() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>()
                .receive("announcements", |_: &Announced| HandlerOutcome::ack());
        })
        .await?;
        tb.settle().await?;

        tb.broker::<Bus>()
            .subscriber("announcements")
            .assert_called_once()
            .with(&Announced {
                service: "orders".to_owned(),
            })
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_message_with_no_address_gets_no_response() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>().respond("quotes.request", quote_of);
        })
        .await?;
        let broker = tb.broker::<Bus>();
        broker.message(&QuoteRequest { id: 1 }).publish().await?;
        broker
            .message(&QuoteRequest { id: 2 })
            .with_headers(reply_to("quotes.inbox"))
            .publish()
            .await?;

        broker.subscriber("quotes.request").assert_called(2);
        broker
            .subscriber("quotes.inbox")
            .assert_called_once()
            .with(&Quote { price: 20 });
        tb.shutdown().await?;
        Ok(())
    })
}

/// Takes its time over every announcement.
#[subscriber(LocalMemorySource::new("announcements"))]
async fn slow_note(_announced: &Announced) -> HandlerOutcome {
    sleep(Duration::from_secs(5)).await;
    HandlerOutcome::ack()
}

#[test]
fn advance_finishes_a_stand_in_that_waits() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>().include(slow_note);
        })
        .await?;
        tb.settle().await?;
        tb.broker::<Bus>()
            .subscriber("announcements")
            .assert_called(0);

        tb.advance(Duration::from_secs(5)).await?;
        tb.broker::<Bus>()
            .subscriber("announcements")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

#[subscriber(LocalMemorySource::new("quotes.request"), reply("quotes.unrouted"))]
async fn quote_reply(request: &QuoteRequest) -> Quote {
    quote_of(request)
}

#[test]
fn a_whole_chain_with_a_transform() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>().include(
                Router::<Bus>::new()
                    .include(quote_reply)
                    .out_reply(LocalMemoryPublish)
                    .transform(ToRequester),
            );
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Order { id: 4 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("quotes.inbox")
            .assert_called_once()
            .with(&Quote { price: 40 });
        tb.shutdown().await?;
        Ok(())
    })
}

/// Acknowledges every record on two threads of its own.
#[subscriber(LocalMemorySource::new("audit.orders"), threads(2))]
async fn audit(_record: &Audited) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[test]
fn a_stand_in_may_ask_for_threads() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>().include(audit);
        })
        .await?;
        tb.broker::<Bus>()
            .message(&Audited { id: 1 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .subscriber("audit.orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

/// Who opened a subscription, in the order it happened.
type Opened = Arc<Mutex<Vec<&'static str>>>;

/// A memory subscription that notes who opened it.
#[derive(Clone)]
struct Noted {
    who: &'static str,
    opened: Opened,
}

impl SubscriptionSource<ConnectedLocalMemoryBroker<8>> for Noted {
    type Subscriber =
        <LocalMemorySource as SubscriptionSource<ConnectedLocalMemoryBroker<8>>>::Subscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "audit.orders"
    }

    async fn subscribe(
        self,
        connected: &ConnectedLocalMemoryBroker<8>,
    ) -> Result<Self::Subscriber, LocalMemoryError> {
        self.opened.lock().expect("not poisoned").push(self.who);
        LocalMemorySource::new("audit.orders")
            .subscribe(connected)
            .await
    }
}

impl RedeliveryAddressed<ConnectedLocalMemoryBroker<8>> for Noted {
    fn redelivery_address(
        &self,
        _connected: &ConnectedLocalMemoryBroker<8>,
    ) -> impl Future<Output = Result<RedeliveryAddress, LocalMemoryError>> {
        ready(Ok(RedeliveryAddress::new("audit.orders")))
    }
}

impl IntoSource for Noted {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

/// Acknowledges an audit record.
struct Acknowledge;

impl Handle<Audited> for Acknowledge {
    fn handle(
        &self,
        _: &Audited,
        (): &(),
        _: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        ready(Ok(()))
    }
}

#[test]
fn stand_ins_open_before_the_subscriptions_of_the_app() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let opened = Opened::default();
        let note = |who| Noted {
            who,
            opened: Arc::clone(&opened),
        };
        let service = RustStream::new(AppInfo::new("orders", "0.1.0"))
            .with_broker(Bus::new(), |b| {
                b.include(subscriber(note("app"), Acknowledge).undocumented().build())
            });
        let tb = TestApp::with(service, |t| {
            t.broker::<Bus>()
                .receive(note("first"), |_: &Audited| HandlerOutcome::ack())
                .receive(note("second"), |_: &Audited| HandlerOutcome::ack());
        })
        .await?;

        assert_eq!(
            *opened.lock().expect("not poisoned"),
            ["first", "second", "app"]
        );
        tb.shutdown().await?;
        Ok(())
    })
}

/// An app whose startup must not be reached, with two brokers of one type.
fn unreachable_app(started: Arc<AtomicU32>) -> RustStream<Identity, ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| {
            started.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Infallible>(())
        })
        .with_broker(Bus::new(), |b| b)
        .with_broker(Bus::new(), |b| b)
}

fn refusal(started: Result<TestApp, TestError>) -> String {
    match started {
        Err(err @ TestError::StandInBroker { .. }) => err.to_string(),
        Err(other) => panic!("expected the stand-in's refusal, got {other}"),
        Ok(_) => panic!("expected the start to fail"),
    }
}

/// The stand-ins of a test, as a function that takes them.
fn absent_broker(t: &mut StandIns<()>) {
    t.broker::<LocalMemoryBroker<3>>()
        .receive("announcements", |_: &Announced| HandlerOutcome::ack());
}

#[test]
fn a_broker_the_app_does_not_have_is_refused_before_it_starts() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let started = Arc::new(AtomicU32::new(0));
        let message = refusal(TestApp::with(unreachable_app(started.clone()), absent_broker).await);

        assert!(message.contains("LocalMemoryBroker<3>"), "{message}");
        assert!(message.contains("does not have"), "{message}");
        assert_eq!(started.load(Ordering::SeqCst), 0);
        Ok(())
    })
}

#[test]
fn a_broker_the_app_has_twice_is_refused_before_it_starts() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let started = Arc::new(AtomicU32::new(0));
        let refused = TestApp::with(unreachable_app(started.clone()), |t| {
            t.broker::<Bus>()
                .receive("announcements", |_: &Announced| HandlerOutcome::ack());
        })
        .await;
        let message = refusal(refused);

        assert!(message.contains("2 times"), "{message}");
        assert_eq!(started.load(Ordering::SeqCst), 0);
        Ok(())
    })
}

/// Two brokers of one type under labels. The one the stand-ins name is registered second.
fn regions() -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker_labeled("us", Bus::new(), |b| b)
        .with_broker_labeled("eu", Bus::new(), |b| b)
}

#[test]
fn a_stand_in_on_a_label_takes_the_messages_of_that_broker() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(regions(), |t| {
            t.broker_named::<Bus>("eu")
                .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
        })
        .await?;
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
        tb.shutdown().await?;
        Ok(())
    })
}

/// A bus and a smaller one of another type, each under a label, in an app whose startup must not be
/// reached.
fn labeled_unreachable_app(started: Arc<AtomicU32>) -> RustStream<Identity, ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| {
            started.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Infallible>(())
        })
        .with_broker_labeled("us", Bus::new(), |b| b)
        .with_broker_labeled("books", LocalMemoryBroker::<4>::new(), |b| b)
}

/// The refusal of a stand-in that names `label`.
async fn label_refusal(label: &str) -> String {
    let started = Arc::new(AtomicU32::new(0));
    let refused = TestApp::with(labeled_unreachable_app(Arc::clone(&started)), |t| {
        t.broker_named::<Bus>(label)
            .receive("audit.orders", |_: &Audited| HandlerOutcome::ack());
    })
    .await;
    assert_eq!(started.load(Ordering::SeqCst), 0, "on_startup ran");
    match refused {
        Err(err @ TestError::StandInLabel { .. }) => err.to_string(),
        Err(other) => panic!("expected the stand-in's refusal, got {other}"),
        Ok(_) => panic!("expected the start to fail"),
    }
}

#[test]
fn a_label_the_app_does_not_give_is_refused_before_it_starts() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let message = label_refusal("asia").await;

        assert!(message.contains(r#"the broker "asia""#), "{message}");
        assert!(message.contains("no broker with that label"), "{message}");
        Ok(())
    })
}

#[test]
fn a_label_of_another_type_is_refused_before_it_starts() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let message = label_refusal("books").await;

        assert!(message.contains(r#"the broker "books" as "#), "{message}");
        assert!(message.contains("LocalMemoryBroker<4>"), "{message}");
        assert!(message.contains("under that label"), "{message}");
        Ok(())
    })
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Created {
    id: u64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Cancelled {
    id: u64,
}

#[derive(InMessages)]
#[in_messages(header = "event")]
enum Event {
    #[in_messages(value = "created")]
    Created(Created),
    #[in_messages(value = "cancelled")]
    Cancelled(Cancelled),
}

fn kind(name: &'static str) -> HeaderMap {
    let mut headers = reply_to("events.inbox");
    headers.insert("event", name);
    headers
}

#[test]
fn a_stand_in_takes_a_set_of_messages() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let tb = TestApp::with(app(), |t| {
            t.broker::<Bus>()
                .receive("events", |event: &Event| match event {
                    Event::Created(_) => HandlerOutcome::ack(),
                    Event::Cancelled(_) => HandlerOutcome::drop(),
                })
                .respond("events.priced", |event: &Event| match event {
                    Event::Created(created) => Quote { price: created.id },
                    Event::Cancelled(cancelled) => Quote {
                        price: cancelled.id + 100,
                    },
                });
        })
        .await?;
        let broker = tb.broker::<Bus>();
        for name in ["events", "events.priced"] {
            broker
                .message(&Created { id: 1 })
                .to(name)
                .with_headers(kind("created"))
                .publish()
                .await?;
            broker
                .message(&Cancelled { id: 2 })
                .to(name)
                .with_headers(kind("cancelled"))
                .publish()
                .await?;
        }

        broker.subscriber("events").assert_called(2);
        assert_eq!(
            broker.subscriber("events").outcomes(),
            [Outcome::Ack, Outcome::Drop],
        );
        assert_eq!(
            broker.published::<Quote>("events.inbox").decoded(),
            [Quote { price: 1 }, Quote { price: 102 }],
        );
        tb.shutdown().await?;
        Ok(())
    })
}

/// The price list a service loads at startup.
struct Prices(u64);

#[subscriber(LocalMemorySource::new("quotes.request"), reply("quotes.unrouted"))]
async fn quote_from_prices(request: &QuoteRequest, ctx: &mut Context<'_, (), Prices>) -> Quote {
    Quote {
        price: request.id * ctx.state().0,
    }
}

#[test]
fn an_included_handler_reads_the_state_of_the_app() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let service = RustStream::new(AppInfo::new("orders", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(Prices(7)))
            .with_broker(Bus::new(), |b| b);
        let tb = TestApp::with(service, |t| {
            t.broker::<Bus>().include(quote_from_prices);
        })
        .await?;
        tb.broker::<Bus>()
            .message(&QuoteRequest { id: 3 })
            .publish()
            .await?;

        tb.broker::<Bus>()
            .published::<Quote>("quotes.unrouted")
            .assert_called_once()
            .with(&Quote { price: 21 });
        tb.shutdown().await?;
        Ok(())
    })
}

/// A subscription the broker refuses.
#[derive(Clone)]
struct RefusedSource;

impl SubscriptionSource<ConnectedLocalMemoryBroker<8>> for RefusedSource {
    type Subscriber =
        <LocalMemorySource as SubscriptionSource<ConnectedLocalMemoryBroker<8>>>::Subscriber;
    type Copies = BrokerMoves;

    fn name(&self) -> &'static str {
        "refused"
    }

    fn subscribe(
        self,
        _connected: &ConnectedLocalMemoryBroker<8>,
    ) -> impl Future<Output = Result<Self::Subscriber, LocalMemoryError>> {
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
    Runtime::new()?.block_on(async {
        let bus = Bus::new();
        // Whether this publisher may still publish tells whether the bus was shut down.
        let sensor = bus.clone().connect().await?.publisher();
        let service = RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(bus, |b| b);
        let started = TestApp::with(service, |t| {
            t.broker::<Bus>()
                .receive(RefusedSource, |_: &Order| HandlerOutcome::ack());
        })
        .await;

        let err = started.expect_err("the broker refused the stand-in");
        assert!(matches!(err, TestError::Subscribe(_)), "{err:?}");
        let sent = sensor.message(&Order { id: 0 }).publish().await;
        assert!(
            matches!(
                sent,
                Err(PublishError::Publish {
                    source: LocalMemoryError::ShutDown,
                    ..
                })
            ),
            "{sent:?}"
        );
        Ok(())
    })
}
