//! The broker capabilities driven through an arena entry, pinned on the manual path: a body
//! bounds the entry's wired value with the capability it needs (`TransactionalPublisher`,
//! `Requester`) and drives that capability's typed form through the entry against the
//! in-memory broker, which carries both natively. No broker type appears in any body. The owned
//! transaction kind through a slot is pinned in `out_slots.rs`.

use std::time::Duration;

use ruststream::OutgoingMessage;
use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

/// The input every body here takes; it declares no name, so the test names one per publish.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
struct Order {
    id: u64,
}

impl OutgoingDestination for Order {
    type Form = CallerName;
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

/// A record with a declared destination, what `#[derive(Outgoing)] #[outgoing(name = ..)]`
/// writes: the publish resolves the name from the type.
macro_rules! record {
    ($name:ident, $destination:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        struct $name {
            id: u64,
        }

        impl OutgoingDestination for $name {
            type Form = FixedName;
            const DESTINATION: &'static str = $destination;
        }

        impl MessageHeaders for $name {
            type Contract = NoHeaders;
        }
    };
}

record!(Settled, "ledger.settled");
record!(Audit, "ledger.audit");
record!(Quoted, "quotes.settled");

// --- the borrowed kind: a scope on the entry, settled atomically ---

struct Journal;

impl OutSlot for Journal {
    const NAME: &'static str = "Journal";
    type Destination = Reads;
}

impl PublishedThrough<Journal> for Settled {}
impl PublishedThrough<Journal> for Audit {}

/// Settles an order inside one broker transaction opened on the entry: both records become
/// visible together on commit, or not at all when the body aborts.
struct SettleAtomically;

impl<J> Handle<Order, (), Outs<(J,)>> for SettleAtomically
where
    J: OutEntry<Journal, Wire: TransactionalPublisher>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(J,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let Ok(scope) = outs.get(Journal).begin().await else {
            return Err(HandlerOutcome::retry());
        };
        if scope
            .message(&Settled { id: order.id })
            .publish()
            .await
            .is_err()
            || scope
                .message(&Audit { id: order.id })
                .publish()
                .await
                .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        if order.id == 0 {
            // An order that turns out invalid after the records were staged: nothing leaves.
            if scope.abort().await.is_err() {
                return Err(HandlerOutcome::retry());
            }
            return Err(HandlerOutcome::drop());
        }
        if scope.commit().await.is_err() {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// A committed scope fans both records out and keeps the slot's attribution; an aborted one
/// leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transactional_entry_settles_its_scope_atomically() {
    let app =
        RustStream::new(AppInfo::new("ledger", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(subscriber("ledger.orders", SettleAtomically).build())
                .out(Journal, TransactionalPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");
    let broker = tb.broker::<MemoryBroker>();

    tb.message(&Order { id: 7 })
        .to("ledger.orders")
        .publish()
        .await
        .expect("publish");
    broker
        .subscriber("ledger.orders")
        .assert_called_once()
        .settled(HandlerOutcome::ack());

    broker
        .published::<Settled>("ledger.settled")
        .assert_called_once()
        .with(&Settled { id: 7 });
    broker
        .published::<Audit>("ledger.audit")
        .assert_called_once()
        .with(&Audit { id: 7 });
    // The scope publishes through the entry's attributed publisher, so the slot sees both.
    assert_eq!(tb.out::<Journal>().messages().len(), 2);

    tb.message(&Order { id: 0 })
        .to("ledger.orders")
        .publish()
        .await
        .expect("publish");
    broker
        .subscriber("ledger.orders")
        .assert_called(2)
        .settled(HandlerOutcome::drop());

    // Aborted: the staged records never reached the broker.
    broker
        .published::<Settled>("ledger.settled")
        .assert_called_once();
    broker
        .published::<Audit>("ledger.audit")
        .assert_called_once();
}

// --- request / reply: a correlated round trip through the entry ---

/// What the requester sends; the responder decodes it as its input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
struct Ask {
    id: u64,
}

/// What the responder answers with, to the inbox the request names; it declares no name of its
/// own because the destination is only known per request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Answer {
    price: u64,
}

impl OutgoingDestination for Answer {
    type Form = CallerName;
}

impl MessageHeaders for Answer {
    type Contract = NoHeaders;
}

struct Answers;

impl OutSlot for Answers {
    const NAME: &'static str = "Answers";
    type Destination = Reads;
}

impl PublishedThrough<Answers> for Answer {}

/// The responder: a plain publishing body that answers where the request's `reply-to` points.
struct Respond;

impl<A> Handle<Ask, (), Outs<(A,)>> for Respond
where
    A: OutEntry<Answers, Wire: Publisher>,
{
    async fn handle(
        &self,
        ask: &Ask,
        outs: &Outs<(A,)>,
        ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let Some(reply_to) = ctx.headers().reply_to().map(str::to_owned) else {
            return Err(HandlerOutcome::drop());
        };
        if outs
            .get(Answers)
            .message(&Answer { price: ask.id * 10 })
            .to(reply_to)
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

struct Quotes;

impl OutSlot for Quotes {
    const NAME: &'static str = "Quotes";
    type Destination = Reads;
}

impl PublishedThrough<Quotes> for Quoted {}

impl OutgoingDestination for Ask {
    type Form = FixedName;
    const DESTINATION: &'static str = "quotes.ask";
}

impl MessageHeaders for Ask {
    type Contract = NoHeaders;
}

impl MessageResponse for Ask {
    type Response = Answer;
}

impl PublishedThrough<Quotes> for Ask {}

/// The requester: asks for a quote through the entry and publishes the answered price through
/// the same entry - the plain builder comes with the `Publisher` supertrait of the bound.
struct AskQuote;

impl<Q> Handle<Order, (), Outs<(Q,)>> for AskQuote
where
    Q: OutEntry<Quotes, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Q,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let slot = outs.get(Quotes);
        let answer = slot
            .message(&Ask { id: order.id })
            .request()
            .response()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
        let quoted = Quoted {
            id: order.id + answer.price,
        };
        slot.message(&quoted)
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
    }
}

/// The requester written on the deprecated trait, whose round trip the entry forwards.
struct AskQuoteInOneCall;

// The deprecated trait is what this body is about.
#[allow(deprecated)]
impl<Q> Handle<Order, (), Outs<(Q,)>> for AskQuoteInOneCall
where
    Q: OutEntry<Quotes, Wire: RequestReply>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Q,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let ask = serde_json::to_vec(&Ask { id: order.id }).expect("an ask serializes");
        let Ok(reply) = outs
            .get(Quotes)
            .request(
                OutgoingMessage::new("quotes.ask", &ask),
                Duration::from_secs(2),
            )
            .await
        else {
            return Err(HandlerOutcome::retry());
        };
        let Ok(answer) = serde_json::from_slice::<Answer>(reply.payload()) else {
            return Err(HandlerOutcome::drop());
        };
        if outs
            .get(Quotes)
            .message(&Quoted {
                id: order.id + answer.price,
            })
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// Runs one order through `asker`'s app: the answer correlates with the question, and both the
/// question and the follow-up publish are attributed to the asking slot.
macro_rules! asks_through_the_entry {
    ($asker:expr) => {{
        let app = RustStream::new(AppInfo::new("quotes", "0.1.0")).with_broker(
            MemoryBroker::new(),
            |b| {
                b.include(subscriber("quotes.ask", Respond).build())
                    .out(Answers, Publish)
                    .include(subscriber("quotes.orders", $asker).build())
                    .out(Quotes, Request)
            },
        );
        let tb = TestApp::start(app).await.expect("harness start");
        let broker = tb.broker::<MemoryBroker>();

        tb.message(&Order { id: 4 })
            .to("quotes.orders")
            .publish()
            .await
            .expect("publish");
        broker
            .subscriber("quotes.orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());

        broker
            .published::<Quoted>("quotes.settled")
            .assert_called_once()
            .with(&Quoted { id: 44 });
        tb.out::<Answers>().assert_called_once();
        // The request itself and the quoted price both left through the requesting entry.
        assert_eq!(tb.out::<Quotes>().messages().len(), 2);
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_that_asks_correlates_its_answer() {
    asks_through_the_entry!(AskQuote);
}

/// The deprecated round trip keeps working through a slot for the services that use it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_reply_entry_correlates_its_reply() {
    asks_through_the_entry!(AskQuoteInOneCall);
}
