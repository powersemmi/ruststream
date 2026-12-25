//! Stand-ins: the subscribers a test adds beside the app, on the other side of what the service
//! requests and publishes.

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublish, MemoryPublisher, MemorySubscriber};
use ruststream::runtime::{
    BlanketLayer, PublishError, PublishLayer, PublishNext, PublishPipeline, RequestError,
};
use ruststream::runtime::{Handler, IntoSource, Outgoing};
use ruststream::testing::{InProcess, Outcome, StandIns, TestApp, TestError};
use ruststream::{
    AddressedCopies, BrokerMoves, DescribeServer, InMessages, RedeliveryAddress,
    RedeliveryAddressed, ServerSpec, SubscriptionSource, register_testable_broker,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time;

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
#[outgoing(name = "orders.priced")]
struct Priced {
    id: u64,
    outcome: String,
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

#[derive(OutSlot)]
#[publishes(Priced)]
struct Orders;

#[derive(OutSlot)]
#[publishes(Audited)]
struct Trail;

/// Requests a quote for the order and publishes what came of it.
#[subscriber("orders")]
async fn price(
    order: &Order,
    Out(pricing): Out<impl Requester, Pricing>,
    Out(orders): Out<impl Publisher, Orders>,
) -> HandlerOutcome {
    let response = pricing
        .message(&QuoteRequest { id: order.id })
        .request()
        .response()
        .await;
    let outcome = response.map_or_else(
        |_: RequestError<_>| "no quote".to_owned(),
        |quote: Quote| format!("price {}", quote.price),
    );
    match orders
        .message(&Priced {
            id: order.id,
            outcome,
        })
        .publish()
        .await
    {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// The service announces itself once it has started, then prices orders.
fn app() -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.after_startup(MemoryPublish, async move |publisher: MemoryPublisher| {
            publisher
                .message(&Announced {
                    service: "orders".to_owned(),
                })
                .publish()
                .await
        })
        .include(price)
        .out(Pricing, Request)
        .out(Orders, Publish)
    })
}

fn quote_of(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}

fn price_of(id: u64) -> Priced {
    Priced {
        id,
        outcome: format!("price {}", id * 10),
    }
}

/// The body both modes run: the request of the handler gets the response of the stand-in.
async fn a_quote_comes_back(tb: &TestApp<()>) -> Result<(), Box<dyn Error>> {
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 4 })
        .publish()
        .await?;

    tb.broker::<MemoryBroker>()
        .subscriber("quotes.request")
        .assert_called_once()
        .with(&QuoteRequest { id: 4 })
        .settled(HandlerOutcome::ack());
    tb.broker::<MemoryBroker>()
        .published::<Priced>("orders.priced")
        .assert_called_once()
        .with(&price_of(4));
    Ok(())
}

#[tokio::test]
async fn a_stand_in_responds_to_the_request_of_a_handler() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .respond("quotes.request", quote_of);
    })
    .await?;
    a_quote_comes_back(&tb).await?;
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_stand_in_receives_what_after_startup_publishes() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .receive("announcements", |_: &Announced| HandlerOutcome::ack());
    })
    .await?;
    tb.settle().await?;

    tb.broker::<MemoryBroker>()
        .subscriber("announcements")
        .assert_called_once()
        .with(&Announced {
            service: "orders".to_owned(),
        })
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}

/// The stand-in settles by the id it was sent: ack, drop, and a retry that comes back.
#[tokio::test]
async fn receive_settles_as_the_closure_says() -> Result<(), Box<dyn Error>> {
    let deliveries = AtomicU32::new(0);
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .receive("orders.priced", move |priced: &Priced| match priced.id {
                1 => HandlerOutcome::ack(),
                2 => HandlerOutcome::drop(),
                _ if deliveries.fetch_add(1, Ordering::SeqCst) == 0 => HandlerOutcome::retry(),
                _ => HandlerOutcome::ack(),
            });
    })
    .await?;
    let broker = tb.broker::<MemoryBroker>();
    for id in [1, 2, 3] {
        broker.message(&price_of(id)).publish().await?;
    }

    broker.subscriber("orders.priced").assert_called(4);
    assert_eq!(
        broker.subscriber("orders.priced").outcomes(),
        [Outcome::Ack, Outcome::Drop, Outcome::Nack, Outcome::Ack,],
    );
    tb.shutdown().await?;
    Ok(())
}

/// A request whose message names no address is taken and gets no response, whether the address is
/// absent, empty or not UTF-8.
#[tokio::test]
async fn a_request_with_no_address_gets_no_response() -> Result<(), Box<dyn Error>> {
    let taken = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&taken);
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .respond("quotes.request", move |request: &QuoteRequest| {
                counted.fetch_add(1, Ordering::SeqCst);
                quote_of(request)
            });
    })
    .await?;
    let broker = tb.broker::<MemoryBroker>();

    broker.message(&QuoteRequest { id: 1 }).publish().await?;
    for address in [&b""[..], &[0xff, 0xfe]] {
        let mut headers = HeaderMap::new();
        headers.insert("reply-to", address.to_vec());
        broker
            .message(&QuoteRequest { id: 2 })
            .with_headers(headers)
            .publish()
            .await?;
    }

    broker.subscriber("quotes.request").assert_called(3);
    assert_eq!(
        broker.subscriber("quotes.request").outcomes(),
        [Outcome::Ack, Outcome::Ack, Outcome::Ack],
    );
    assert_eq!(
        taken.load(Ordering::SeqCst),
        3,
        "the closure runs either way"
    );
    // Neither the subscription's own name, which holds the three requests alone, nor the name a
    // response falls back to.
    broker
        .published::<QuoteRequest>("quotes.request")
        .assert_called(3);
    broker.published::<Quote>("").assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_response_goes_to_the_address_the_message_names() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .respond("quotes.request", quote_of);
    })
    .await?;
    let broker = tb.broker::<MemoryBroker>();
    let mut headers = HeaderMap::new();
    headers.insert("reply-to", "quotes.inbox");
    broker
        .message(&QuoteRequest { id: 5 })
        .with_headers(headers)
        .publish()
        .await?;

    broker
        .published::<Quote>("quotes.inbox")
        .assert_called_once()
        .with(&Quote { price: 50 });
    tb.shutdown().await?;
    Ok(())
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
    let mut headers = HeaderMap::new();
    headers.insert("event", name);
    headers.insert("reply-to", "events.inbox");
    headers
}

#[tokio::test]
async fn a_stand_in_takes_a_set_of_messages() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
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
    let broker = tb.broker::<MemoryBroker>();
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
}

#[tokio::test]
async fn a_descriptor_takes_the_place_of_a_name() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .respond(MemorySource::new("quotes.request"), quote_of);
    })
    .await?;
    a_quote_comes_back(&tb).await?;
    tb.shutdown().await?;
    Ok(())
}

/// Takes its time over an announcement.
#[subscriber("announcements")]
async fn slow_note(announced: &Announced) -> HandlerOutcome {
    time::sleep(Duration::from_secs(60)).await;
    let _ = announced;
    HandlerOutcome::ack()
}

#[tokio::test(start_paused = true)]
async fn advance_finishes_a_stand_in_that_waits() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>().include(slow_note);
    })
    .await?;
    tb.advance(Duration::from_secs(60)).await?;

    tb.broker::<MemoryBroker>()
        .subscriber("announcements")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}

/// The price list a service loads at startup.
struct Prices(u64);

#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote_from_prices(request: &QuoteRequest, ctx: &mut Context<'_, (), Prices>) -> Quote {
    Quote {
        price: request.id * ctx.state().0,
    }
}

fn priced_app() -> impl App<State = Prices> {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Prices(7)))
        .with_broker(MemoryBroker::new(), |b| b)
}

#[tokio::test]
async fn an_included_handler_reads_the_state_of_the_app() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(priced_app(), |t| {
        t.broker::<MemoryBroker>().include(quote_from_prices);
    })
    .await?;
    tb.broker::<MemoryBroker>()
        .message(&QuoteRequest { id: 3 })
        .publish()
        .await?;

    tb.broker::<MemoryBroker>()
        .published::<Quote>("quotes.unrouted")
        .assert_called_once()
        .with(&Quote { price: 21 });
    tb.shutdown().await?;
    Ok(())
}

#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote_reply(request: &QuoteRequest) -> Quote {
    quote_of(request)
}

#[tokio::test]
async fn a_whole_chain_with_a_transform() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>().include(
            Router::<MemoryBroker>::new()
                .include(quote_reply)
                .out_reply(Publish)
                .transform(ToRequester),
        );
    })
    .await?;
    a_quote_comes_back(&tb).await?;
    tb.broker::<MemoryBroker>()
        .published::<Quote>("quotes.unrouted")
        .assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

/// Writes an audit record for every priced order.
#[subscriber("orders.priced")]
async fn audit(priced: &Priced, Out(trail): Out<impl Publisher, Trail>) -> HandlerOutcome {
    match trail.message(&Audited { id: priced.id }).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[tokio::test]
async fn a_stand_in_publishes_through_an_out_slot() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .respond("quotes.request", quote_of)
            .include(
                Router::<MemoryBroker>::new()
                    .include(audit)
                    .out(Trail, Publish),
            );
    })
    .await?;
    a_quote_comes_back(&tb).await?;

    tb.broker::<MemoryBroker>()
        .published::<Audited>("audit.orders")
        .assert_called_once()
        .with(&Audited { id: 4 });
    tb.shutdown().await?;
    Ok(())
}

/// Lets the app's own tasks run before it acknowledges.
#[subscriber("announcements")]
async fn busy_note(announced: &Announced) -> HandlerOutcome {
    for _ in 0..64 {
        yield_now().await;
    }
    let _ = announced;
    HandlerOutcome::ack()
}

#[tokio::test]
async fn settle_waits_for_the_work_of_a_stand_in() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>().include(busy_note);
    })
    .await?;
    tb.settle().await?;

    tb.broker::<MemoryBroker>()
        .subscriber("announcements")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}

/// A second broker type: an in-memory broker under a name of its own.
#[derive(Debug, Clone, Default)]
pub(super) struct Ledger(MemoryBroker);

impl Broker for Ledger {
    type Error = MemoryError;
    type Connected = ConnectedMemoryBroker;

    fn connect(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        self.0.connect()
    }
}

impl DescribeServer for Ledger {
    fn describe_server(&self) -> ServerSpec {
        self.0.describe_server()
    }
}

impl InProcess for Ledger {
    async fn connect_in_process(self) -> Result<Self::Connected, Self::Error> {
        self.0.connect().await
    }
}

register_testable_broker!(Ledger);

/// An app whose startup must not be reached.
fn unreachable_app(started: Arc<AtomicU32>) -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| {
            started.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Infallible>(())
        })
        .with_broker(MemoryBroker::new(), |b| b)
        .with_broker(MemoryBroker::new(), |b| b)
}

fn refusal<State>(started: Result<TestApp<State>, TestError>) -> String {
    match started {
        Err(err @ TestError::StandInBroker { .. }) => err.to_string(),
        Err(other) => panic!("expected the stand-in's refusal, got {other}"),
        Ok(_) => panic!("expected the start to fail"),
    }
}

#[tokio::test]
async fn a_stand_in_names_a_broker_the_app_does_not_have() {
    let started = Arc::new(AtomicU32::new(0));
    let message = refusal(
        TestApp::with(unreachable_app(Arc::clone(&started)), |t| {
            // Naming the broker is enough.
            t.broker::<Ledger>();
        })
        .await,
    );

    assert!(message.contains("Ledger"), "{message}");
    assert!(message.contains("does not have"), "{message}");
    assert_eq!(started.load(Ordering::SeqCst), 0, "on_startup ran");
}

#[tokio::test]
async fn a_stand_in_names_a_broker_the_app_has_twice() {
    let started = Arc::new(AtomicU32::new(0));
    let message = refusal(
        TestApp::with(unreachable_app(Arc::clone(&started)), |t| {
            t.broker::<MemoryBroker>()
                .respond("quotes.request", quote_of);
        })
        .await,
    );

    assert!(message.contains("MemoryBroker"), "{message}");
    assert!(message.contains("2 times"), "{message}");
    assert!(message.contains("broker_named(label)"), "{message}");
    assert_eq!(started.load(Ordering::SeqCst), 0, "on_startup ran");
}

#[tokio::test]
async fn the_first_refusal_wins() {
    let message = refusal(
        TestApp::with(app(), |t| {
            t.broker::<Ledger>();
            t.broker::<Counted>();
        })
        .await,
    );
    assert!(message.contains("Ledger"), "{message}");
}

/// The names of the subscriptions, in the order they opened.
type Opened = Arc<Mutex<Vec<&'static str>>>;

/// A memory subscription that notes who opened it.
#[derive(Clone)]
struct Noted {
    who: &'static str,
    opened: Opened,
}

impl SubscriptionSource<ConnectedMemoryBroker> for Noted {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &'static str {
        "audit.orders"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        self.opened.lock().expect("not poisoned").push(self.who);
        MemorySource::new("audit.orders").subscribe(connected).await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Noted {
    fn redelivery_address(
        &self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        let _ = connected;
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
    ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
        ready(Ok(()))
    }
}

/// A stand-in is open before the app may send it anything.
#[tokio::test]
async fn stand_ins_open_before_the_subscriptions_of_the_app() -> Result<(), Box<dyn Error>> {
    let opened = Opened::default();
    let of_app = Noted {
        who: "app",
        opened: Arc::clone(&opened),
    };
    let service = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(subscriber(of_app, Acknowledge).undocumented().build())
        });
    let tb = TestApp::with(service, |t| {
        let note = |who| Noted {
            who,
            opened: Arc::clone(&opened),
        };
        t.broker::<MemoryBroker>()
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
}

/// Yet another broker type, which no app of these tests has.
struct Counted;

impl Broker for Counted {
    type Error = MemoryError;
    type Connected = ConnectedMemoryBroker;

    fn connect(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        MemoryBroker::new().connect()
    }
}

#[tokio::test]
async fn stand_ins_sit_on_brokers_of_two_types() -> Result<(), Box<dyn Error>> {
    let two = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b)
        .with_broker(Ledger(MemoryBroker::new()), |b| b);
    let tb = TestApp::with(two, |t| {
        t.broker::<MemoryBroker>()
            .receive("announcements", |_: &Announced| HandlerOutcome::ack());
        t.broker::<Ledger>()
            .receive("announcements", |_: &Announced| HandlerOutcome::drop());
    })
    .await?;
    let announced = Announced {
        service: "orders".to_owned(),
    };
    tb.broker::<MemoryBroker>()
        .message(&announced)
        .publish()
        .await?;
    tb.broker::<Ledger>().message(&announced).publish().await?;

    tb.broker::<MemoryBroker>()
        .subscriber("announcements")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<Ledger>()
        .subscriber("announcements")
        .assert_called_once()
        .settled(HandlerOutcome::drop());
    tb.shutdown().await?;
    Ok(())
}

/// Counts the deliveries the app's layer wraps.
#[derive(Clone)]
struct CountDeliveries(Arc<AtomicU32>);

struct Counting<H> {
    inner: H,
    count: Arc<AtomicU32>,
}

impl<M, C, S, H> Handler<M, C, S> for Counting<H>
where
    M: Sync,
    C: Send,
    S: Send + Sync,
    H: Handler<M, C, S>,
{
    async fn handle(&self, msg: &M, ctx: &mut Context<'_, C, S>) -> HandlerOutcome {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.inner.handle(msg, ctx).await
    }
}

impl BlanketLayer for CountDeliveries {
    fn apply<M, C, S, H>(&self, handler: H) -> impl Handler<M, C, S> + 'static
    where
        M: Send + Sync + 'static,
        C: Send + 'static,
        S: Send + Sync + 'static,
        H: Handler<M, C, S> + 'static,
    {
        Counting {
            inner: handler,
            count: Arc::clone(&self.0),
        }
    }
}

/// Counts the publishes the app's publish layer sees.
#[derive(Clone)]
struct CountPublishes(Arc<AtomicU32>);

impl PublishLayer for CountPublishes {
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a {
        self.0.fetch_add(1, Ordering::SeqCst);
        next.run(out)
    }
}

#[tokio::test]
async fn the_layers_of_the_app_see_the_messages_of_the_app_only() -> Result<(), Box<dyn Error>> {
    let delivered = Arc::new(AtomicU32::new(0));
    let published = Arc::new(AtomicU32::new(0));
    let layered = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .layer(CountDeliveries(Arc::clone(&delivered)))
        .publish_layer(CountPublishes(Arc::clone(&published)))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(price).out(Pricing, Request).out(Orders, Publish)
        });
    let tb = TestApp::with(layered, |t| {
        t.broker::<MemoryBroker>()
            .respond("quotes.request", quote_of)
            .receive("orders.priced", |_: &Priced| HandlerOutcome::ack());
    })
    .await?;
    a_quote_comes_back(&tb).await?;

    // The app's own handler ran once; it published the request and the priced order. The
    // response of the stand-in passes neither.
    assert_eq!(delivered.load(Ordering::SeqCst), 1);
    assert_eq!(published.load(Ordering::SeqCst), 2);
    tb.shutdown().await?;
    Ok(())
}

/// A subscription the broker refuses.
#[derive(Clone)]
struct RefusedSource;

impl SubscriptionSource<ConnectedMemoryBroker> for RefusedSource {
    type Subscriber = MemorySubscriber;
    type Copies = BrokerMoves;

    fn name(&self) -> &'static str {
        "refused"
    }

    fn subscribe(
        self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<MemorySubscriber, MemoryError>> {
        ready(Err(MemoryError::ShutDown))
    }
}

impl IntoSource for RefusedSource {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

/// The bus, and a publisher on it: whether it may still publish tells whether the bus was shut
/// down.
async fn bus_and_sensor() -> Result<(MemoryBroker, MemoryPublisher), MemoryError> {
    let bus = MemoryBroker::new();
    let sensor = bus.clone().connect().await?.publisher();
    Ok((bus, sensor))
}

async fn bus_is_shut_down(sensor: &MemoryPublisher) -> bool {
    matches!(
        sensor.message(&Order { id: 0 }).publish().await,
        Err(PublishError::Publish {
            source: MemoryError::ShutDown,
            ..
        })
    )
}

#[tokio::test]
async fn a_refused_stand_in_fails_the_start_and_shuts_the_bus_down() -> Result<(), Box<dyn Error>> {
    let (bus, sensor) = bus_and_sensor().await?;
    let service = RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(bus, |b| b);
    let started = TestApp::with(service, |t| {
        t.broker::<MemoryBroker>()
            .receive(RefusedSource, |_: &Order| HandlerOutcome::ack());
    })
    .await;

    let err = started.expect_err("the broker refused the stand-in");
    assert!(matches!(err, TestError::Subscribe(_)), "{err:?}");
    assert!(bus_is_shut_down(&sensor).await);
    Ok(())
}

#[tokio::test]
async fn a_failed_after_startup_hook_shuts_the_bus_down_under_a_stand_in()
-> Result<(), Box<dyn Error>> {
    let (bus, sensor) = bus_and_sensor().await?;
    let service = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(bus, |b| b)
        .after_startup(async |_state| Err::<(), _>(io::Error::other("the hook gives up")));
    let started = TestApp::with(service, |t| {
        t.broker::<MemoryBroker>()
            .receive("orders", |_: &Order| HandlerOutcome::ack());
    })
    .await;

    let err = started.expect_err("the hook failed");
    assert!(matches!(err, TestError::Startup(_)), "{err:?}");
    assert!(bus_is_shut_down(&sensor).await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_same_body_runs_against_a_running_broker() -> Result<(), Box<dyn Error>> {
    for live in [false, true] {
        let announced = Arc::new(Notify::new());
        let heard = Arc::clone(&announced);
        let stand_ins = move |t: &mut StandIns<()>| {
            t.broker::<MemoryBroker>()
                .respond("quotes.request", quote_of)
                .receive("announcements", move |_: &Announced| {
                    heard.notify_one();
                    HandlerOutcome::ack()
                });
        };
        let tb = if live {
            TestApp::with_live(app(), stand_ins).await?
        } else {
            TestApp::with(app(), stand_ins).await?
        };
        a_quote_comes_back(&tb).await?;
        // A live settle does not wait for what `after_startup` publishes, only for a handler that
        // is running: the stand-in says when it has the announcement.
        announced.notified().await;
        tb.settle().await?;
        tb.broker::<MemoryBroker>()
            .subscriber("announcements")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_start_refuses_a_missing_broker() {
    let message = refusal(
        TestApp::with_live(app(), |t| {
            t.broker::<Ledger>();
        })
        .await,
    );
    assert!(message.contains("Ledger"), "{message}");
}

#[tokio::test(start_paused = true)]
async fn a_live_start_refuses_a_paused_clock() {
    let started = TestApp::with_live(app(), |_| {}).await;
    assert!(matches!(started, Err(TestError::PausedClock)));
}

/// How long a stand-in asks its first delivery to wait.
const LATER: Duration = Duration::from_secs(1);

#[tokio::test(start_paused = true)]
async fn a_stand_in_asks_for_a_retry_later() -> Result<(), Box<dyn Error>> {
    let deliveries = AtomicU32::new(0);
    let tb = TestApp::with(app(), |t| {
        t.broker::<MemoryBroker>()
            .receive("orders.priced", move |_: &Priced| {
                match deliveries.fetch_add(1, Ordering::SeqCst) {
                    0 => HandlerOutcome::retry_after(LATER),
                    _ => HandlerOutcome::ack(),
                }
            });
    })
    .await?;
    let broker = tb.broker::<MemoryBroker>();
    broker.message(&price_of(1)).publish().await?;
    broker
        .subscriber("orders.priced")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(LATER));

    tb.advance(LATER).await?;
    tb.broker::<MemoryBroker>()
        .subscriber("orders.priced")
        .assert_called(2)
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}
