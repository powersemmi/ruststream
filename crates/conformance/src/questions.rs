//! A question and its answer between two handlers of one app, the way a service's own test drives
//! them.
//!
//! [`capabilities::requester`](super::capabilities::requester) holds a requester to its contract
//! one call at a time. The suites here hold the broker to what a service gets of it: a handler
//! asks through its slot, a subscriber mounted on the name of the question returns the answer,
//! and [`ToRequester`](ruststream_runtime::ToRequester) sends it back to the address the question
//! names. [`in_process`] runs the app under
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
//! use ruststream::conformance::questions::{self, Answers, Asks, Questions, SuiteNames};
//! use ruststream::memory::prelude::*;
//!
//! fn app(names: SuiteNames, asks: Asks, answers: Answers) -> impl App {
//!     RustStream::new(AppInfo::new("questions", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
//!         b.include(subscriber(MemorySource::new(names.orders()), asks).build())
//!             .out(Questions, Request)
//!             .include(
//!                 subscriber(MemorySource::new(names.questions()), answers)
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
//! fn questions_are_answered_in_process() {
//!     questions::in_process::<MemoryBroker, _, _>(app);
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
use tokio::sync::Notify;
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

/// How long a question of the suite waits for its answer.
const PATIENCE: Duration = Duration::from_secs(5);
/// How long a question nobody answers waits.
const SILENCE: Duration = Duration::from_millis(500);
/// How long one scenario may take before the suite calls it a hang.
const SCENARIO_LIMIT: Duration = Duration::from_secs(60);
/// What an order says to make its handler ask where nobody answers.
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
    questions: String,
    unrouted: String,
}

impl SuiteNames {
    fn unique() -> Self {
        let run = unique_subject("conformance.asks");
        Self {
            orders: format!("{run}.orders"),
            questions: format!("{run}.questions"),
            unrouted: format!("{run}.unrouted"),
        }
    }

    /// Where the suite sends the orders: the subscription of [`Asks`].
    #[must_use]
    pub fn orders(&self) -> &str {
        &self.orders
    }

    /// Where the questions go: the subscription of [`Answers`].
    #[must_use]
    pub fn questions(&self) -> &str {
        &self.questions
    }

    /// The name of the mount site for an answer whose question names no address.
    #[must_use]
    pub fn unrouted(&self) -> &str {
        &self.unrouted
    }
}

/// Bytes that travel as they are, so the suite asks the broker crate for no codec but the one the
/// answer is encoded with.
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
    /// What the suite sends to the asking handler.
    Order
}
bytes_message! {
    /// The question the handler asks.
    Question
}

// The answer is text: encoded with the codec of the reply position, decoded with the slot's.
#[diagnostic::do_not_recommend]
impl MessageResponse for Question {
    type Response = String;
}

/// The slot the questions leave through; bind the broker's request policy to it.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone, Copy)]
pub struct Questions;

impl OutSlot for Questions {
    const NAME: &'static str = "Questions";
    type Destination = Reads;
}

impl PublishedThrough<Questions> for Question {}

/// What the two handlers tell the suite.
#[derive(Debug, Default)]
struct Seen {
    /// What came of each order: the order, and the answer or the step that failed.
    outcomes: Mutex<Vec<(String, String)>>,
    /// The answering handler has a question in its hands.
    arrived: Notify,
}

/// The handler that asks: one question per order.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone)]
pub struct Asks {
    seen: Arc<Seen>,
    questions: String,
}

impl<Slot> Handle<Order, (), Outs<(Slot,)>> for Asks
where
    Slot: OutEntry<Questions, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Slot,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let order = order.text();
        let outcome = if order == TO_NOBODY {
            let nobody = format!("{}.nobody", self.questions);
            let question = Question(order.clone().into_bytes());
            let asked = outs
                .get(Questions)
                .message(&question)
                .timeout(SILENCE)
                .to(nobody)
                .request();
            words(asked.response().await)
        } else {
            let question = Question(order.clone().into_bytes());
            let asked = outs
                .get(Questions)
                .message(&question)
                .timeout(PATIENCE)
                .to(self.questions.as_str())
                .request()
                .await;
            match asked {
                Ok(asked) => {
                    // The question is on its way before anybody waits for the answer: the handler
                    // goes on only once the other one has it.
                    if timeout(PATIENCE, self.seen.arrived.notified())
                        .await
                        .is_err()
                    {
                        "the question did not arrive before its answer was waited for".to_owned()
                    } else {
                        words(asked.response().await)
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

/// What came of a question, for the suite to compare and to print.
fn words<E: fmt::Display>(answer: Result<String, RequestError<E>>) -> String {
    match answer {
        Ok(answer) => answer,
        Err(err) => format!("no answer: {err}"),
    }
}

/// The handler that answers: it returns the answer and nothing else.
///
/// # Examples
///
/// See the [module](self).
#[derive(Debug, Clone)]
pub struct Answers {
    seen: Arc<Seen>,
}

impl Handle<Question, String> for Answers {
    fn handle(
        &self,
        question: &Question,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<String, HandlerOutcome>> {
        self.seen.arrived.notify_one();
        ready(Ok(answer_to(&question.text())))
    }
}

fn answer_to(question: &str) -> String {
    format!("the answer to {question}")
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
            .expect("questions: the app did not settle after an order; a question hangs")
        {
            sent.expect("questions: the app must take an order and settle");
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
                let mut of_the_order = seen.iter().filter(|(asked, _)| *asked == order);
                let (_, outcome) = of_the_order
                    .next()
                    .unwrap_or_else(|| panic!("questions: the order {order:?} was not handled"));
                assert!(
                    of_the_order.next().is_none(),
                    "questions: the order {order:?} was handled twice",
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
        let first = "one question";
        assert_eq!(
            self.outcomes::<B>(&[first]).await,
            [answer_to(first)],
            "questions: the answer a subscriber returns must reach the handler that asked",
        );
        // The test sees both sides: the question on the slot and with its subscriber.
        self.tb
            .out::<Questions>()
            .assert_called_once()
            .with_raw(first.as_bytes());
        self.tb
            .broker::<B>()
            .subscriber(self.names.questions())
            .assert_called_once()
            .settled(HandlerOutcome::ack());

        let at_once = ["alpha", "beta", "gamma"];
        assert_eq!(
            self.outcomes::<B>(&at_once).await,
            at_once.map(answer_to),
            "questions: every one of the questions asked at once must get its own answer",
        );

        let unanswered = self.outcomes::<B>(&[TO_NOBODY]).await.remove(0);
        assert!(
            unanswered.starts_with("no answer"),
            "questions: a question nobody answers must end in an error; it got {unanswered:?}",
        );
    }
}

/// Builds the app of `compose` with the suite's handlers.
fn composed<A, Compose>(compose: &Compose) -> (A, SuiteNames, Arc<Seen>)
where
    Compose: Fn(SuiteNames, Asks, Answers) -> A,
{
    let names = SuiteNames::unique();
    let seen = Arc::new(Seen::default());
    let asks = Asks {
        seen: Arc::clone(&seen),
        questions: names.questions.clone(),
    };
    let answers = Answers {
        seen: Arc::clone(&seen),
    };
    (compose(names.clone(), asks, answers), names, seen)
}

/// Runs the app under `TestApp::start`: the broker connects in process, and the clock is paused.
///
/// The checks are those of [`live`]. On a paused clock they say more: the clock moves by itself
/// once nothing of the app can run, so a transport that leaves an answer lying about lets it run
/// to the end of the question's time.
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
    Compose: Fn(SuiteNames, Asks, Answers) -> A,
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
                .expect("questions: the app must start in process");
            let run = Run { tb, names, seen };
            run.scenarios::<B>().await;
            stop(run.tb).await;
        });
}

/// Runs the app under `TestApp::start_live`: the broker connects to the real server.
///
/// One order is asked and answered, three are asked at once, and one is asked where nobody
/// answers. The asking handler starts to wait only once the answering one has the question.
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
    Compose: Fn(SuiteNames, Asks, Answers) -> A,
{
    let (app, names, seen) = composed(&compose);
    let tb = TestApp::start_live(app)
        .await
        .expect("questions: the app must start against the broker");
    let run = Run { tb, names, seen };
    run.scenarios::<B>().await;
    stop(run.tb).await;
}

async fn stop<State: Send + Sync + 'static>(tb: TestApp<State>) {
    let stopped: Result<(), Box<dyn Error>> = tb.shutdown().await.map_err(Into::into);
    stopped.expect("questions: the app must stop cleanly");
}
