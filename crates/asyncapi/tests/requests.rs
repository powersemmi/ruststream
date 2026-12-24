//! A request in the generated document: the response is the `reply` of the operation that
//! sends it, on a channel whose address is decided per request.

use std::array::TryFromSliceError;

use ruststream::PairError;
use ruststream::asyncapi::build_spec;
use ruststream::codec::{CborCodec, JsonCodec};
use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher, MemoryRequester};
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
enum Response {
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
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "any.request", response = Response)]
struct AnyRequest {
    id: u64,
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "framed.request", response = Framed)]
struct FramedRequest {
    id: u64,
}

#[derive(Debug, Serialize, JsonSchema, Outgoing)]
#[outgoing(name = "receipts.request", response = Receipt)]
struct ReceiptRequest {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest, AnyRequest, FramedRequest, ReceiptRequest)]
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

/// The mount site names a codec for the responses: they carry its media type, the request that of
/// its own, and a type that reads its own bytes none.
#[test]
fn the_responses_carry_the_media_type_of_their_codec() {
    let service = || RustStream::new(AppInfo::new("orders", "0.1.0"));
    let cbor_responses = service().with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .codec(JsonCodec)
            .response_codec(CborCodec)
    });
    let json_responses = service().with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .response_codec(JsonCodec)
            .codec(CborCodec)
    });
    for (app, request, response) in [
        (cbor_responses, "application/json", "application/cbor"),
        (json_responses, "application/cbor", "application/json"),
    ] {
        let doc = document(&app);
        let messages = &doc["components"]["messages"];
        assert_eq!(messages["QuoteRequest"]["contentType"], request);
        assert_eq!(messages["Quote"]["contentType"], response);
        assert_eq!(messages["NotSold"]["contentType"], response);
        assert_eq!(messages["Receipt"]["contentType"], Value::Null);
    }
}

/// One response: the reply names it, and the message carries its schema, its description and the
/// media type of the slot's codec.
#[test]
fn the_response_is_the_reply_of_the_request() {
    let doc = document(&app());
    let operation = &doc["operations"]["send_orders_quotes_request"];
    assert_eq!(operation["action"], "send");
    assert_eq!(
        operation["reply"],
        json!({
            "channel": { "$ref": "#/channels/quotes.request.response" },
            "messages": [{ "$ref": "#/channels/quotes.request.response/messages/Quote" }],
        })
    );
    let channel = &doc["channels"]["quotes.request.response"];
    assert_eq!(channel["address"], Value::Null);
    assert_eq!(
        channel["messages"],
        json!({ "Quote": { "$ref": "#/components/messages/Quote" } })
    );
    let quote = &doc["components"]["messages"]["Quote"];
    assert_eq!(quote["description"], "The price of one item.");
    assert_eq!(quote["contentType"], "application/json");
    assert!(quote["payload"]["properties"]["price"].is_object());
    // The request itself is documented as any message of the slot.
    assert_eq!(
        doc["channels"]["quotes.request"]["address"],
        "quotes.request"
    );
}

/// Every variant of a set is listed, under the rule that picks it.
#[test]
fn every_variant_of_a_response_is_listed() {
    let doc = document(&app());
    let reply = &doc["operations"]["send_orders_any_request"]["reply"];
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
            "#/channels/any.request.response/messages/Quote",
            "#/channels/any.request.response/messages/NotSold",
            "#/channels/any.request.response/messages/Receipt",
        ]
    );
    let not_sold = &doc["components"]["messages"]["NotSold"];
    assert_eq!(
        not_sold["headers"]["properties"]["kind"],
        json!({ "const": "not-sold" })
    );
    // A set read by a codec lists its models too, whatever codec the slot has.
    assert_eq!(
        names(&doc["operations"]["send_orders_framed_request"]["reply"]),
        [
            "#/channels/framed.request.response/messages/Quote",
            "#/channels/framed.request.response/messages/NotSold",
        ]
    );
}

/// A response that reads its own bytes has no schema and no media type, by design.
#[test]
fn a_response_in_its_own_format_is_listed_without_a_schema() {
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

/// The policy that says where a response is addressed.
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

/// A broker that says where the response goes has it in the document, two handlers
/// that send one request share its response channel, and a real channel of that name stays its own.
#[test]
fn the_responses_of_one_request_share_a_channel_of_their_own() {
    #[subscriber("quotes.request.response")]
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
    let first = &doc["operations"]["send_orders_quotes_request"]["reply"];
    assert_eq!(
        first["address"]["location"], "$message.header#/reply-to",
        "{first}"
    );
    assert_eq!(
        first["channel"]["$ref"],
        "#/channels/quotes.request.response_2"
    );
    assert_eq!(
        doc["operations"]["send_orders_again_quotes_request"]["reply"],
        *first
    );
    assert_eq!(
        doc["channels"]["quotes.request.response"]["address"],
        "quotes.request.response"
    );
}

/// The policy of a reply whose destination the request names.
#[derive(Clone, Copy)]
struct AddressedPublish;

impl PublishPolicy<ConnectedMemoryBroker> for AddressedPublish {
    type Live = MemoryPublisher;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<MemoryPublisher, PairError> {
        Publish.pair(connected).await
    }

    fn reply_address_location(&self) -> Option<&'static str> {
        Some("$message.header#/reply-to")
    }
}

/// The channel of a reply sent to the address its request names has no address either, and the
/// responses to a request never land on it.
#[test]
fn a_reply_channel_without_an_address_takes_no_responses() {
    #[derive(Debug, Serialize, JsonSchema, Outgoing)]
    struct Greeting {
        text: String,
    }

    #[subscriber("greetings", reply("quotes.request.response"))]
    async fn greet(_order: &Order) -> Greeting {
        Greeting {
            text: "hello".to_owned(),
        }
    }

    let app =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(price)
                .out(Pricing, Request)
                .include(price_again)
                .out(Pricing, Request)
                .include(greet)
                .out_reply(AddressedPublish)
                .transform(ToRequester)
        });
    let doc = document(&app);
    let greetings = &doc["channels"]["quotes.request.response"];
    assert_eq!(greetings["address"], Value::Null);
    assert_eq!(
        greetings["messages"],
        json!({ "Greeting": { "$ref": "#/components/messages/Greeting" } })
    );
    for operation in [
        "send_orders_quotes_request",
        "send_orders_again_quotes_request",
    ] {
        assert_eq!(
            doc["operations"][operation]["reply"]["channel"]["$ref"],
            "#/channels/quotes.request.response_2"
        );
    }
}
