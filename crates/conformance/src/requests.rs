//! A request and its response between two handlers of one app, the way a service's own test drives
//! them.
//!
//! [`capabilities::requester`](super::capabilities::requester) holds a requester to its contract
//! one call at a time. The suites here hold the broker to what a service gets of it: a handler
//! sends a request through its slot, a subscriber mounted on the name of the request returns the
//! response, and [`ToRequester`](ruststream_runtime::ToRequester) sends it back to the address the
//! request names. [`in_process`] runs the app under
//! [`TestApp::start`](https://docs.rs/ruststream/latest/ruststream/testing/struct.TestApp.html#method.start),
//! on the broker's in-process transport and a paused clock; [`live`] runs the same app against the
//! real broker.
//!
//! The broker crate writes the app, on its own sources and policies, and the suite brings the
//! handlers:
//!
//! ```no_run
//! # #[cfg(feature = "json")]
//! # mod demo {
//! use ruststream::conformance::requests::{self, Requests, Responds, SendsRequests, SuiteNames};
//! use ruststream::memory::prelude::*;
//!
//! fn app(names: SuiteNames, requesting: SendsRequests, responding: Responds) -> impl App {
//!     RustStream::new(AppInfo::new("requests", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
//!         b.include(subscriber(MemorySource::new(names.orders()), requesting).build())
//!             .out(Requests, Request)
//!             .include(
//!                 subscriber(MemorySource::new(names.requests()), responding)
//!                     .reply()
//!                     .to(names.unrouted().to_owned())
//!                     .build(),
//!             )
//!             .out_reply(Publish)
//!             .transform(ToRequester)
//!     })
//! }
//!
//! #[test]
//! fn requests_get_their_responses_in_process() {
//!     requests::in_process::<MemoryBroker, _, _>(app);
//! }
//! # }
//! # fn main() {}
//! ```

use std::convert::Infallible;
use std::error::Error;
use std::fmt;
use std::future::ready;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::join_all;
use tokio::runtime;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::helpers::unique_subject;
use ruststream_core::wire::{Serialized, WireBytes};
use ruststream_core::{
    CallerName, DefaultPublish, EncodeBuf, MessageHeaders, NoHeaders, OutgoingDestination,
    PublishPolicy, Publisher, Requester, SendBroker,
};
use ruststream_runtime::{
    Context, Deserialized, Handle, HandlerOutcome, Input, MessageResponse, MessageWire, OutEntry,
    OutSlot, Outs, PublishedThrough, Reads, RequestError, SerializedWire, SoloDeserialized,
};
use ruststream_runtime_tokio::App;
use ruststream_testing::TestApp;

/// How long a request of the suite waits for its response.
const PATIENCE: Duration = Duration::from_secs(5);
/// How long a request nobody responds to waits.
const SILENCE: Duration = Duration::from_millis(500);
/// How long one scenario may take before the suite calls it a hang.
const SCENARIO_LIMIT: Duration = Duration::from_secs(60);
/// What an order says to make its handler send a request where nobody responds.
const TO_NOBODY: &str = "to nobody";

/// The names one run of the suite uses: every run has names of its own, so runs against one server
/// never meet.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone)]
pub struct SuiteNames {
    orders: String,
    requests: String,
    unrouted: String,
}

impl SuiteNames {
    fn unique() -> Self {
        let run = unique_subject("conformance.requests");
        Self {
            orders: format!("{run}.orders"),
            requests: format!("{run}.requests"),
            unrouted: format!("{run}.unrouted"),
        }
    }

    /// Where the suite sends the orders: the subscription of [`SendsRequests`].
    #[must_use]
    pub fn orders(&self) -> &str {
        &self.orders
    }

    /// Where the requests go: the subscription of [`Responds`].
    #[must_use]
    pub fn requests(&self) -> &str {
        &self.requests
    }

    /// The name of the mount site for a response whose request names no address.
    #[must_use]
    pub fn unrouted(&self) -> &str {
        &self.unrouted
    }
}

/// Bytes that travel as they are, so the suite asks the broker crate for no codec but the one the
/// response is encoded with.
macro_rules! bytes_message {
    ($(#[$docs:meta])* $name:ident) => {
        $(#[$docs])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name(Vec<u8>);

        impl $name {
            fn text(&self) -> String {
                String::from_utf8_lossy(&self.0).into_owned()
            }
        }

        impl Deserialized for $name {
            type Output<'a> = Self;
            type Error = Infallible;

            fn from_payload(payload: &[u8]) -> Result<Self, Infallible> {
                Ok(Self(payload.to_vec()))
            }
        }

        impl Input for $name {
            type Axis = SoloDeserialized<Self>;
        }

        impl Serialized for $name {
            type Error = Infallible;

            fn wire_bytes(&self, _buf: &mut EncodeBuf) -> Result<WireBytes<'_>, Infallible> {
                Ok(WireBytes::Own(&self.0))
            }
        }

        // Out of the lists rustc prints for a service's own message.
        #[diagnostic::do_not_recommend]
        impl MessageWire for $name {
            type Wire = SerializedWire;
        }

        impl OutgoingDestination for $name {
            type Form = CallerName;
        }

        impl MessageHeaders for $name {
            type Contract = NoHeaders;
        }
    };
}

bytes_message! {
    /// What the suite sends to the requesting handler.
    Order
}
bytes_message! {
    /// The request the handler sends.
    SuiteRequest
}

// The response is text: encoded with the codec of the reply position, decoded with the slot's.
#[diagnostic::do_not_recommend]
impl MessageResponse for SuiteRequest {
    type Response = String;
}

/// The slot the requests leave through; bind the broker's request policy to it.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone, Copy)]
pub struct Requests;

impl OutSlot for Requests {
    const NAME: &'static str = "Requests";
    type Destination = Reads;
}

impl PublishedThrough<Requests> for SuiteRequest {}

/// What the two handlers tell the suite.
#[derive(Debug)]
struct Seen {
    /// What came of each order: the order, and the response or the step that failed.
    outcomes: Mutex<Vec<(String, String)>>,
    /// One permit per request the responding handler has had in its hands: several may arrive
    /// before anybody waits, and each counts.
    arrived: Semaphore,
}

/// The handler that sends requests: one per order.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone)]
pub struct SendsRequests {
    seen: Arc<Seen>,
    requests: String,
}

impl<Slot> Handle<Order, (), Outs<(Slot,)>> for SendsRequests
where
    Slot: OutEntry<Requests, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Slot,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let order = order.text();
        let outcome = if order == TO_NOBODY {
            let nobody = format!("{}.nobody", self.requests);
            let request = SuiteRequest(order.clone().into_bytes());
            let sending = outs
                .get(Requests)
                .message(&request)
                .timeout(SILENCE)
                .to(nobody)
                .request();
            words(sending.response().await)
        } else {
            let request = SuiteRequest(order.clone().into_bytes());
            let sent = outs
                .get(Requests)
                .message(&request)
                .timeout(PATIENCE)
                .to(self.requests.as_str())
                .request()
                .await;
            match sent {
                Ok(sent) => {
                    // The request is on its way before anybody waits for the response: the handler
                    // goes on only once the other one has it.
                    if let Ok(Ok(arrived)) = timeout(PATIENCE, self.seen.arrived.acquire()).await {
                        arrived.forget();
                        words(sent.response().await)
                    } else {
                        "the request did not arrive before its response was waited for".to_owned()
                    }
                }
                Err(err) => words(Err(err)),
            }
        };
        self.seen
            .outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((order, outcome));
        Ok(())
    }
}

/// What came of a request, for the suite to compare and to print.
fn words<E: fmt::Display>(response: Result<String, RequestError<E>>) -> String {
    match response {
        Ok(response) => response,
        Err(err) => format!("no response: {err}"),
    }
}

/// The handler that responds: it returns the response and nothing else.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone)]
pub struct Responds {
    seen: Arc<Seen>,
}

impl Handle<SuiteRequest, String> for Responds {
    fn handle(
        &self,
        request: &SuiteRequest,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<String, HandlerOutcome>> {
        self.seen.arrived.add_permits(1);
        ready(Ok(response_to(&request.text())))
    }
}

fn response_to(request: &str) -> String {
    format!("the response to {request}")
}

/// One started app of the suite.
struct Run<State> {
    tb: TestApp<State>,
    names: SuiteNames,
    seen: Arc<Seen>,
}

impl<State: Send + Sync + 'static> Run<State> {
    /// Sends `orders` at once and returns what came of each, in the order they were sent.
    async fn outcomes<B>(&self, orders: &[&str]) -> Vec<String>
    where
        B: SendBroker,
        B::Connected: DefaultPublish,
        <<B::Connected as DefaultPublish>::Policy as PublishPolicy<B::Connected>>::Live: Publisher,
    {
        let broker = self.tb.broker::<B>();
        let orders: Vec<Order> = orders
            .iter()
            .map(|order| Order(order.as_bytes().to_vec()))
            .collect();
        let sent = join_all(orders.iter().map(|order| {
            broker
                .message(order)
                .to(self.names.orders.as_str())
                .publish()
        }));
        for sent in timeout(SCENARIO_LIMIT, sent)
            .await
            .expect("requests: the app did not settle after an order; a request hangs")
        {
            sent.expect("requests: the app must take an order and settle");
        }
        let seen = self
            .seen
            .outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        orders
            .iter()
            .map(|order| {
                let order = order.text();
                let mut of_the_order = seen.iter().filter(|(handled, _)| *handled == order);
                let (_, outcome) = of_the_order
                    .next()
                    .unwrap_or_else(|| panic!("requests: the order {order:?} was not handled"));
                assert!(
                    of_the_order.next().is_none(),
                    "requests: the order {order:?} was handled twice",
                );
                outcome.clone()
            })
            .collect()
    }

    /// Every scenario, against the started app.
    async fn scenarios<B>(&self)
    where
        B: SendBroker,
        B::Connected: DefaultPublish,
        <<B::Connected as DefaultPublish>::Policy as PublishPolicy<B::Connected>>::Live: Publisher,
    {
        let first = "one request";
        assert_eq!(
            self.outcomes::<B>(&[first]).await,
            [response_to(first)],
            "requests: the response a subscriber returns must reach the requester",
        );
        // The test sees both sides: the request on the slot and with its subscriber.
        self.tb
            .out::<Requests>()
            .assert_called_once()
            .with_raw(first.as_bytes());
        self.tb
            .broker::<B>()
            .subscriber(self.names.requests())
            .assert_called_once()
            .settled(HandlerOutcome::ack());

        let at_once = ["alpha", "beta", "gamma"];
        assert_eq!(
            self.outcomes::<B>(&at_once).await,
            at_once.map(response_to),
            "requests: each of the requests sent at once must get its own response",
        );

        let without_response = self.outcomes::<B>(&[TO_NOBODY]).await.remove(0);
        assert!(
            without_response.starts_with("no response"),
            "requests: a request nobody responds to must end in an error; it got {without_response:?}",
        );
    }
}

/// Builds the app of `compose` with the suite's handlers.
fn composed<A, Compose>(compose: &Compose) -> (A, SuiteNames, Arc<Seen>)
where
    Compose: Fn(SuiteNames, SendsRequests, Responds) -> A,
{
    let names = SuiteNames::unique();
    let seen = Arc::new(Seen {
        outcomes: Mutex::default(),
        arrived: Semaphore::new(0),
    });
    let requesting = SendsRequests {
        seen: Arc::clone(&seen),
        requests: names.requests.clone(),
    };
    let responding = Responds {
        seen: Arc::clone(&seen),
    };
    (compose(names.clone(), requesting, responding), names, seen)
}

/// Runs the app under `TestApp::start`: the broker connects in process, and the clock is paused.
///
/// The checks are those of [`live`]. On a paused clock they say more: the clock moves by itself
/// once nothing of the app can run, so a transport that leaves a response lying about lets it run
/// to the end of the request's time.
///
/// The suite runs on a current-thread runtime of its own, so call it from a plain `#[test]`.
///
/// # Examples
///
/// See the [module](self).
///
/// # Panics
///
/// Panics with a descriptive message if any step violates the contract.
pub fn in_process<B, A, Compose>(compose: Compose)
where
    B: SendBroker,
    B::Connected: DefaultPublish,
    <<B::Connected as DefaultPublish>::Policy as PublishPolicy<B::Connected>>::Live: Publisher,
    A: App<State: Send + Sync + 'static>,
    Compose: Fn(SuiteNames, SendsRequests, Responds) -> A,
{
    runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a runtime for the suite")
        .block_on(async {
            let (app, names, seen) = composed(&compose);
            let tb = TestApp::start(app)
                .await
                .expect("requests: the app must start in process");
            let run = Run { tb, names, seen };
            run.scenarios::<B>().await;
            stop(run.tb).await;
        });
}

/// Runs the app under `TestApp::start_live`: the broker connects to the real server.
///
/// One order sends a request and gets its response, three send theirs at once, and one sends it
/// where nobody responds. The requesting handler starts to wait only once the responding one has
/// the request.
///
/// # Examples
///
/// See the [module](self).
///
/// # Panics
///
/// Panics with a descriptive message if any step violates the contract.
pub async fn live<B, A, Compose>(compose: Compose)
where
    B: SendBroker,
    B::Connected: DefaultPublish,
    <<B::Connected as DefaultPublish>::Policy as PublishPolicy<B::Connected>>::Live: Publisher,
    A: App<State: Send + Sync + 'static>,
    Compose: Fn(SuiteNames, SendsRequests, Responds) -> A,
{
    let (app, names, seen) = composed(&compose);
    let tb = TestApp::start_live(app)
        .await
        .expect("requests: the app must start against the broker");
    let run = Run { tb, names, seen };
    run.scenarios::<B>().await;
    stop(run.tb).await;
}

async fn stop<State: Send + Sync + 'static>(tb: TestApp<State>) {
    let stopped: Result<(), Box<dyn Error>> = tb.shutdown().await.map_err(Into::into);
    stopped.expect("requests: the app must stop cleanly");
}
