//! A question in the generated document: the answer is the `reply` of the operation that asks,
//! on a channel whose address is decided per question.

use std::array::TryFromSliceError;

use ruststream::PairError;
use ruststream::asyncapi::build_spec;
use ruststream::codec::{CborCodec, JsonCodec};
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryRequester};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Serialize, Deserialize, JsonSchema, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

/// The price of one item.
#[derive(Debug, Serialize, Deserialize, JsonSchema, MessageInfo)]
struct Quote {
    price: u64,
}

/// The item is not for sale.
#[derive(Debug, Serialize, Deserialize, JsonSchema, MessageInfo)]
struct NotSold {
    reason: String,
}

/// A receipt in a wire format of its own.
#[derive(Deserialized, MessageInfo)]
#[wire(decode = Receipt::read)]
#[allow(dead_code)]
struct Receipt {
    id: u8,
}

impl Receipt {
    fn read(payload: &[u8]) -> Result<Self, TryFromSliceError> {
        <[u8; 1]>::try_from(payload).map(|[id]| Self { id })
    }
}

#[derive(InMessages)]
#[in_messages(header = "kind")]
#[allow(dead_code)]
enum Answer {
    #[in_messages(value = "quote")]
    Quote(Quote),
    #[in_messages(value = "not-sold")]
    NotSold(NotSold),
    #[in_messages(value = "receipt")]
    Receipt(Receipt),
}

#[derive(InMessages)]
#[in_messages(by_codec)]
#[allow(dead_code)]
enum Framed {
    Quote(Quote),
    NotSold(NotSold),
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "quotes.ask", response = Quote)]
struct Ask {
    id: u64,
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "any.ask", response = Answer)]
struct AskAny {
    id: u64,
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "framed.ask", response = Framed)]
struct AskFramed {
    id: u64,
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "receipts.ask", response = Receipt)]
struct AskReceipt {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Ask, AskAny, AskFramed, AskReceipt)]
struct Pricing;

#[subscriber("orders")]
async fn price(_order: &Order, Out(_pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("orders.again")]
async fn price_again(
    _order: &Order,
    Out(_pricing): Out<impl Requester, Pricing>,
) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn document(app: &RustStream) -> Value {
    let json = build_spec(app).to_json().expect("the document serializes");
    serde_json::from_str(&json).expect("valid JSON")
}

fn app() -> RustStream {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price).out(Pricing, Request)
    })
}

/// The mount site names a codec for the answers: they carry its media type, the question that of
/// its own, and a type that reads its own bytes none.
#[test]
fn the_answers_carry_the_media_type_of_their_codec() {
    let service = || RustStream::new(AppInfo::new("orders", "0.1.0"));
    let cbor_answers = service().with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .codec(JsonCodec)
            .response_codec(CborCodec)
    });
    let json_answers = service().with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .response_codec(JsonCodec)
            .codec(CborCodec)
    });
    for (app, question, answer) in [
        (cbor_answers, "application/json", "application/cbor"),
        (json_answers, "application/cbor", "application/json"),
    ] {
        let doc = document(&app);
        let messages = &doc["components"]["messages"];
        assert_eq!(messages["Ask"]["contentType"], question);
        assert_eq!(messages["Quote"]["contentType"], answer);
        assert_eq!(messages["NotSold"]["contentType"], answer);
        assert_eq!(messages["Receipt"]["contentType"], Value::Null);
    }
}

/// One answer: the reply names it, and the message carries its schema, its description and the
/// media type of the slot's codec.
#[test]
fn the_answer_is_the_reply_of_the_question() {
    let doc = document(&app());
    let asks = &doc["operations"]["send_orders_quotes_ask"];
    assert_eq!(asks["action"], "send");
    assert_eq!(
        asks["reply"],
        json!({
            "channel": { "$ref": "#/channels/quotes.ask.response" },
            "messages": [{ "$ref": "#/channels/quotes.ask.response/messages/Quote" }],
        })
    );
    let channel = &doc["channels"]["quotes.ask.response"];
    assert_eq!(channel["address"], Value::Null);
    assert_eq!(
        channel["messages"],
        json!({ "Quote": { "$ref": "#/components/messages/Quote" } })
    );
    let quote = &doc["components"]["messages"]["Quote"];
    assert_eq!(quote["description"], "The price of one item.");
    assert_eq!(quote["contentType"], "application/json");
    assert!(quote["payload"]["properties"]["price"].is_object());
    // The question itself is documented as any message of the slot.
    assert_eq!(doc["channels"]["quotes.ask"]["address"], "quotes.ask");
}

/// Every variant of a set is listed, under the rule that picks it.
#[test]
fn every_variant_of_an_answer_is_listed() {
    let doc = document(&app());
    let reply = &doc["operations"]["send_orders_any_ask"]["reply"];
    let names = |reply: &Value| -> Vec<String> {
        let messages = reply["messages"].as_array().expect("a list of messages");
        messages
            .iter()
            .map(|message| message["$ref"].as_str().expect("a reference").to_owned())
            .collect()
    };
    assert_eq!(
        names(reply),
        [
            "#/channels/any.ask.response/messages/Quote",
            "#/channels/any.ask.response/messages/NotSold",
            "#/channels/any.ask.response/messages/Receipt",
        ]
    );
    let not_sold = &doc["components"]["messages"]["NotSold"];
    assert_eq!(
        not_sold["headers"]["properties"]["kind"],
        json!({ "const": "not-sold" })
    );
    // A set that asks the codec lists its models too, whatever codec the slot has.
    assert_eq!(
        names(&doc["operations"]["send_orders_framed_ask"]["reply"]),
        [
            "#/channels/framed.ask.response/messages/Quote",
            "#/channels/framed.ask.response/messages/NotSold",
        ]
    );
}

/// An answer that reads its own bytes has no schema and no media type, by design.
#[test]
fn an_answer_in_its_own_format_is_listed_without_a_schema() {
    let app = app();
    let doc = document(&app);
    let receipt = &doc["components"]["messages"]["Receipt"];
    assert_eq!(receipt["payload"], Value::Null);
    assert_eq!(receipt["contentType"], Value::Null);
    assert_eq!(
        build_spec(&app).messages_without_schema(),
        Vec::<&str>::new()
    );
}

/// The policy that says where an answer is addressed.
#[derive(Clone, Copy)]
struct AddressedRequest;

impl PublishPolicy<ConnectedMemoryBroker> for AddressedRequest {
    type Live = MemoryRequester;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<MemoryRequester, PairError> {
        Request.pair(connected).await
    }

    fn reply_address_location(&self) -> Option<&'static str> {
        Some("$message.header#/reply-to")
    }
}

/// A broker that says where the answer goes has it in the document, two handlers asking one
/// question share its answers' channel, and a real channel of that name stays its own.
#[test]
fn the_answers_of_one_question_share_a_channel_of_their_own() {
    #[subscriber("quotes.ask.response")]
    async fn unrelated(_order: &Order) -> HandlerOutcome {
        HandlerOutcome::ack()
    }

    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(price)
                .out(Pricing, AddressedRequest)
                .include(price_again)
                .out(Pricing, AddressedRequest)
                .include(unrelated)
        });
    let doc = document(&app);
    let first = &doc["operations"]["send_orders_quotes_ask"]["reply"];
    assert_eq!(
        first["address"]["location"], "$message.header#/reply-to",
        "{first}"
    );
    assert_eq!(first["channel"]["$ref"], "#/channels/quotes.ask.response_2");
    assert_eq!(
        doc["operations"]["send_orders_again_quotes_ask"]["reply"],
        *first
    );
    assert_eq!(
        doc["channels"]["quotes.ask.response"]["address"],
        "quotes.ask.response"
    );
}
