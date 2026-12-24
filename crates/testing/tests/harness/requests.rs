//! A service that sends a request and a subscriber that responds, in one `TestApp`: both sides of
//! the request, what comes between the sending and the response, and what a test does when nobody
//! responds.

use std::convert::Infallible;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use ruststream::codec::JsonCodec;
use ruststream::memory::prelude::*;
use ruststream::runtime::RequestError;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time::{self, Instant};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Outgoing)]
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

/// What the requesting handler made of the response.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "orders.priced")]
struct Priced {
    id: u64,
    outcome: String,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

#[derive(OutSlot)]
#[publishes(Priced)]
struct Orders;

fn outcome<E>(response: Result<Quote, RequestError<E>>) -> String {
    match response {
        Ok(quote) => format!("price {}", quote.price),
        Err(RequestError::NotSent(_)) => "not sent".to_owned(),
        Err(RequestError::TimedOut) => "timed out".to_owned(),
        Err(RequestError::Decode(_)) => "unreadable".to_owned(),
        Err(_) => "failed".to_owned(),
    }
}

/// Sends a request, waits, and says what came of it.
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
    let priced = Priced {
        id: order.id,
        outcome: outcome(response),
    };
    match orders.message(&priced).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}

fn service() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price).out(Pricing, Request).out(Orders, Publish)
    })
}

fn with_quotes() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .out(Orders, Publish)
            .include(quote)
            .out_reply(Publish)
            .transform(ToRequester)
    })
}

/// A subscriber on the name of the request receives it like any message, and its reply reaches
/// the waiting handler.
#[tokio::test]
async fn a_reply_handler_responds_to_the_request() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(with_quotes()).await?;
    let broker = tb.broker::<MemoryBroker>();
    broker.message(&Order { id: 4 }).publish().await?;

    tb.out::<Pricing>()
        .assert_called_once()
        .decoded_as::<QuoteRequest>()
        .with(&QuoteRequest { id: 4 });
    broker
        .published::<QuoteRequest>("quotes.request")
        .assert_called_once()
        .with(&QuoteRequest { id: 4 });
    broker
        .subscriber("quotes.request")
        .assert_called_once()
        .with(&QuoteRequest { id: 4 })
        .settled(HandlerOutcome::ack());
    tb.out::<Orders>()
        .assert_called_once()
        .decoded_as::<Priced>()
        .with(&Priced {
            id: 4,
            outcome: "price 40".to_owned(),
        });
    broker
        .subscriber("orders")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    // The response went to the request's own address, not to the name the reply declares.
    broker
        .published::<Quote>("quotes.unrouted")
        .assert_not_called();
    tb.shutdown().await?;
    Ok(())
}

#[derive(OutSlot)]
#[publishes(Quote)]
struct Responses;

/// Responds by hand, to the address it reads off the request.
#[subscriber("quotes.request")]
async fn quote_by_hand(
    request: &QuoteRequest,
    ctx: &mut Context<'_>,
    Out(responses): Out<impl Publisher, Responses>,
) -> HandlerOutcome {
    let Some(inbox) = ctx.headers().reply_to().map(str::to_owned) else {
        return HandlerOutcome::drop();
    };
    let quote = Quote {
        price: request.id + 1,
    };
    match responses.message(&quote).to(inbox).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// A response published to the address the request names is as good as a reply.
#[tokio::test]
async fn a_handler_responds_by_publishing_to_the_address() -> Result<(), Box<dyn Error>> {
    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(price)
                .out(Pricing, Request)
                .out(Orders, Publish)
                .include(quote_by_hand)
                .out(Responses, Publish)
        });
    let tb = TestApp::start(app).await?;
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 4 })
        .publish()
        .await?;

    tb.out::<Responses>()
        .assert_called_once()
        .decoded_as::<Quote>()
        .with(&Quote { price: 5 });
    tb.out::<Orders>()
        .assert_called_once()
        .decoded_as::<Priced>()
        .with(&Priced {
            id: 4,
            outcome: "price 5".to_owned(),
        });
    Ok(())
}

/// The request is with its subscriber from `request().await` on, while the requester is
/// still at work: the handler goes on only once the subscriber has the request in its hands.
#[tokio::test]
async fn the_request_arrives_before_anyone_waits_for_the_response() -> Result<(), Box<dyn Error>> {
    #[derive(Clone, FromRef)]
    struct Seen {
        seen: Arc<Notify>,
    }

    #[subscriber("orders")]
    async fn request_and_work(
        order: &Order,
        State(seen): State<Arc<Notify>>,
        Out(pricing): Out<impl Requester, Pricing>,
        Out(orders): Out<impl Publisher, Orders>,
    ) -> HandlerOutcome {
        let Ok(sent) = pricing
            .message(&QuoteRequest { id: order.id })
            .request()
            .await
        else {
            return HandlerOutcome::retry();
        };
        seen.notified().await;
        let working = Priced {
            id: order.id,
            outcome: "sent".to_owned(),
        };
        if orders.message(&working).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
        let priced = Priced {
            id: order.id,
            outcome: outcome(sent.response().await),
        };
        match orders.message(&priced).publish().await {
            Ok(()) => HandlerOutcome::ack(),
            Err(_) => HandlerOutcome::retry(),
        }
    }

    #[subscriber("quotes.request", reply("quotes.unrouted"))]
    async fn seen_quote(request: &QuoteRequest, State(seen): State<Arc<Notify>>) -> Quote {
        seen.notify_one();
        Quote {
            price: request.id * 10,
        }
    }

    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| {
            Ok::<_, Infallible>(Seen {
                seen: Arc::new(Notify::new()),
            })
        })
        .with_broker(MemoryBroker::new(), |b| {
            b.include(request_and_work)
                .out(Pricing, Request)
                .out(Orders, Publish)
                .include(seen_quote)
                .out_reply(Publish)
                .transform(ToRequester)
        });
    let tb = TestApp::start(app).await?;
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 4 })
        .publish()
        .await?;

    let outcomes: Vec<String> = tb
        .out::<Orders>()
        .decoded_as::<Priced>()
        .decoded()
        .into_iter()
        .map(|priced| priced.outcome)
        .collect();
    assert_eq!(outcomes, ["sent", "price 40"]);
    Ok(())
}

/// Nobody responds: the time of the request is the test's, and `advance` reaches its end.
#[tokio::test(start_paused = true)]
async fn a_request_without_a_response_times_out_on_the_clock_of_the_test()
-> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(service()).await?;
    let started = Instant::now();
    let broker = tb.broker::<MemoryBroker>();
    let order = Order { id: 4 };
    let (published, advanced) = tokio::join!(broker.message(&order).publish(), async {
        // The request goes out before the clock moves.
        yield_now().await;
        tb.advance(Duration::from_secs(10)).await
    });
    published?;
    advanced?;

    assert_eq!(started.elapsed(), Duration::from_secs(10));
    tb.out::<Orders>()
        .assert_called_once()
        .decoded_as::<Priced>()
        .with(&Priced {
            id: 4,
            outcome: "timed out".to_owned(),
        });
    Ok(())
}

/// A paused clock moves by itself only when nothing can run, and only to the next timer: a
/// subscriber that is about to respond, or that takes its own time to, is never overtaken by the
/// end of the request's time.
#[tokio::test(start_paused = true)]
async fn a_slow_response_is_not_overtaken_by_the_timeout() -> Result<(), Box<dyn Error>> {
    #[subscriber("quotes.request", reply("quotes.unrouted"))]
    async fn slow_quote(request: &QuoteRequest) -> Quote {
        for _ in 0..100 {
            yield_now().await;
        }
        time::sleep(Duration::from_secs(9)).await;
        Quote {
            price: request.id * 10,
        }
    }

    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(price)
                .out(Pricing, Request)
                .out(Orders, Publish)
                .include(slow_quote)
                .out_reply(Publish)
                .transform(ToRequester)
        });
    let tb = TestApp::start(app).await?;
    let started = Instant::now();
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 4 })
        .publish()
        .await?;

    assert_eq!(started.elapsed(), Duration::from_secs(9));
    tb.out::<Orders>().decoded_as::<Priced>().with(&Priced {
        id: 4,
        outcome: "price 40".to_owned(),
    });
    Ok(())
}

/// What a handler does with a request it does not wait for itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaves {
    /// Drops it.
    Dropped,
    /// Hands it to a task of its own that waits for the response.
    InATask,
    /// Keeps it aside, where nobody waits for it.
    Aside,
}

/// The state of the app that leaves its requests.
#[derive(Clone, FromRef)]
struct Left {
    leaves: Leaves,
    finished: Arc<Notify>,
}

fn leaving(leaves: Leaves, finished: Arc<Notify>) -> impl App {
    #[subscriber("orders")]
    async fn request_and_leave(
        order: &Order,
        State(leaves): State<Leaves>,
        State(finished): State<Arc<Notify>>,
        Out(pricing): Out<impl Requester, Pricing>,
    ) -> HandlerOutcome {
        let request = QuoteRequest { id: order.id };
        // The task outlives the handler, so the request takes a codec of its own along.
        let sent = pricing
            .message(&request)
            .with_codec(JsonCodec)
            .request()
            .await;
        let Ok(sent) = sent else {
            return HandlerOutcome::retry();
        };
        match leaves {
            Leaves::Dropped => drop(sent),
            Leaves::InATask => {
                tokio::spawn(async move {
                    let _ = sent.response().await;
                    finished.notify_one();
                });
            }
            Leaves::Aside => {
                tokio::spawn(async move {
                    finished.notified().await;
                    drop(sent);
                });
            }
        }
        HandlerOutcome::ack()
    }

    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Left { leaves, finished }))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(request_and_leave).out(Pricing, Request)
        })
}

/// A request without a response is work in progress for as long as it has time left: a settle
/// waits for it wherever it is, and not at all for one that was dropped.
#[tokio::test(start_paused = true)]
async fn a_settle_waits_for_a_request_in_flight() -> Result<(), Box<dyn Error>> {
    for (leaves, waited) in [
        (Leaves::Dropped, Duration::ZERO),
        (Leaves::InATask, Duration::from_secs(10)),
        (Leaves::Aside, Duration::from_secs(10)),
    ] {
        let finished = Arc::new(Notify::new());
        let tb = TestApp::start(leaving(leaves, Arc::clone(&finished))).await?;
        let started = Instant::now();
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 4 })
            .publish()
            .await?;
        tb.settle().await?;
        assert_eq!(started.elapsed(), waited, "{leaves:?}");
        tb.shutdown().await?;
    }
    Ok(())
}

/// One worker sends requests and another subscription responds: the requester holds its only
/// worker while it
/// waits, and the orders behind it wait their turn.
#[tokio::test(start_paused = true)]
async fn orders_behind_one_worker_are_priced_in_turn() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(with_quotes()).await?;
    let broker = tb.broker::<MemoryBroker>();
    let orders = [1, 2, 3].map(|id| Order { id });
    let started = Instant::now();
    let [first, second, third] = &orders;
    let (first, second, third) = tokio::join!(
        broker.message(first).publish(),
        broker.message(second).publish(),
        broker.message(third).publish(),
    );
    first?;
    second?;
    third?;

    let outcomes: Vec<String> = tb
        .out::<Orders>()
        .decoded_as::<Priced>()
        .decoded()
        .into_iter()
        .map(|priced| priced.outcome)
        .collect();
    assert_eq!(outcomes, ["price 10", "price 20", "price 30"]);
    assert_eq!(started.elapsed(), Duration::ZERO, "no request timed out");
    Ok(())
}

/// Two brokers of one app: the request goes out on the broker its policy was bound to, and the
/// response comes back on the same one.
#[tokio::test(start_paused = true)]
async fn two_brokers_keep_their_requests_apart() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker_labeled("east", MemoryBroker::new(), |b| {
            b.include(price)
                .out(Pricing, Request)
                .out(Orders, Publish)
                .include(quote)
                .out_reply(Publish)
                .transform(ToRequester)
        })
        .with_broker_labeled("west", MemoryBroker::new(), |b| {
            b.include(price).out(Pricing, Request).out(Orders, Publish)
        });
    let tb = TestApp::start(app).await?;
    let order = Order { id: 4 };
    let started = Instant::now();
    tb.broker_named("east").message(&order).publish().await?;
    assert_eq!(started.elapsed(), Duration::ZERO);
    tb.broker_named("west").message(&order).publish().await?;
    assert_eq!(started.elapsed(), Duration::from_secs(10));

    let priced = |label| {
        tb.broker_named(label)
            .published::<Priced>("orders.priced")
            .decoded()
    };
    assert_eq!(priced("east")[0].outcome, "price 40");
    assert_eq!(priced("west")[0].outcome, "timed out");
    tb.broker_named("west")
        .published::<QuoteRequest>("quotes.request")
        .assert_called_once();
    Ok(())
}

/// Two apps in one test, driven at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_apps_send_requests_at_once() -> Result<(), Box<dyn Error>> {
    let first = TestApp::start(with_quotes()).await?;
    let second = TestApp::start(with_quotes()).await?;
    let (one, two) = (Order { id: 1 }, Order { id: 2 });
    let (left, right) = tokio::join!(
        first.message(&one).publish(),
        second.message(&two).publish()
    );
    left?;
    right?;
    for (tb, price) in [(&first, "price 10"), (&second, "price 20")] {
        let priced = tb.out::<Orders>().decoded_as::<Priced>().decoded();
        assert_eq!(priced.len(), 1);
        assert_eq!(priced[0].outcome, price);
    }
    Ok(())
}
