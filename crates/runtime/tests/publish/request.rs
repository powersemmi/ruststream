//! `.request()`: the second way to end the publish builder. A request leaves the way a publish
//! does, and its response is read by the rules of a handler's input.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::error::Error;
use std::fmt::Debug;
use std::future::ready;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::codec::{CborCodec, Codec, CodecError, FrameNames, JsonCodec};
use ruststream::memory::prelude::*;
use ruststream::memory::{MemoryRequester, RequestError as MemoryRequestError};
use ruststream::runtime::{
    Outgoing, PublishContext, PublishError, PublishLayer, PublishNext, PublishPipeline,
    RequestError, SlotContext,
};
use ruststream::testing::TestApp;
use ruststream::{
    AckError, ConnectedBroker, FromFramework, NoResponse, OutgoingFor, PendingResponse,
    PublishOutcome, Settle, Take,
};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

#[derive(Debug, PartialEq, Serialize, Deserialize, JsonSchema, Outgoing)]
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
#[outgoing(name = "orders.outcome")]
struct Said(String);

#[derive(OutSlot)]
#[publishes(QuoteRequest)]
struct Pricing;

#[derive(OutSlot)]
#[publishes(Said)]
struct Outcomes;

/// The outcome of a request in words: the response, or the step that failed.
fn words<Response: Debug, E>(response: Result<Response, RequestError<E>>) -> Said {
    Said(match response {
        Ok(response) => format!("{response:?}"),
        Err(RequestError::NotSent(PublishError::Encode(_))) => "did not encode".to_owned(),
        Err(RequestError::NotSent(PublishError::Publish { .. })) => "not taken".to_owned(),
        Err(RequestError::TimedOut) => "timed out".to_owned(),
        Err(RequestError::Decode(_)) => "did not decode".to_owned(),
        Err(_) => "failed otherwise".to_owned(),
    })
}

/// Publishes what came of a request; the delivery is settled by whether that went out.
async fn say(outcomes: &impl Publisher, said: Said) -> HandlerOutcome {
    match outcomes.message(&said).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[subscriber("orders")]
async fn price(
    order: &Order,
    Out(pricing): Out<impl Requester, Pricing>,
    Out(outcomes): Out<impl Publisher, Outcomes>,
) -> HandlerOutcome {
    // The request is a temporary of this statement; the sent one outlives it.
    let sent = pricing
        .message(&QuoteRequest { id: order.id })
        .request()
        .await;
    let response = match sent {
        Ok(sent) => sent.response().await,
        Err(err) => Err(err),
    };
    say(outcomes, words(response)).await
}

#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}

/// Runs one order through `app` and returns what its handler said.
async fn said_by(app: impl App) -> Result<String, Box<dyn Error>> {
    said_in(app, JsonCodec).await
}

/// [`said_by`], with the order written in `codec`.
async fn said_in(app: impl App, codec: impl Codec) -> Result<String, Box<dyn Error>> {
    let tb = TestApp::start(app).await?;
    let broker = tb.broker::<MemoryBroker>();
    broker
        .message(&Order { id: 4 })
        .with_codec(codec)
        .publish()
        .await?;
    broker
        .subscriber("orders")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    let mut said = tb.out::<Outcomes>().decoded_as::<Said>().decoded();
    tb.shutdown().await?;
    assert_eq!(said.len(), 1, "one order, one outcome: {said:?}");
    Ok(said.remove(0).0)
}

/// The app every scenario starts from.
macro_rules! service {
    () => {
        RustStream::new(AppInfo::new("orders", "0.1.0"))
    };
}

/// Stamps the messages of the slot.
#[derive(Clone)]
struct Stamp;

impl<Options> PublishTransform<ForSlot, Options> for Stamp {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, cx: &SlotContext<'_>) {
        out.headers_mut().insert("slot", cx.slot().to_owned());
    }
}

/// Stamps every message of the app.
#[derive(Clone)]
struct Envelope;

impl PublishLayer for Envelope {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("layer", "envelope");
        next.run(out).await
    }
}

/// A request passes the transforms of its slot and the publish layers of the app, and the
/// harness sees it as they left it.
#[tokio::test]
async fn a_request_travels_the_publish_path_of_its_slot() -> Result<(), Box<dyn Error>> {
    let app = service!()
        .publish_layer(Envelope)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(price)
                .out(Pricing, Request)
                .transform(Stamp)
                .out(Outcomes, Publish)
                .include(quote)
                .out_reply(Publish)
                .transform(ToRequester)
        });
    let tb = TestApp::start(app).await?;
    tb.broker::<MemoryBroker>()
        .message(&Order { id: 4 })
        .publish()
        .await?;

    let slot = tb.out::<Pricing>();
    let sent = slot.messages();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].name(), "quotes.request");
    assert_eq!(sent[0].headers().get_str("slot"), Some("Pricing"));
    assert_eq!(sent[0].headers().get_str("layer"), Some("envelope"));
    tb.out::<Outcomes>()
        .decoded_as::<Said>()
        .with(&Said("Quote { price: 40 }".to_owned()));
    Ok(())
}

/// Reports success without passing a request on.
#[derive(Clone)]
struct Swallow;

impl PublishLayer for Swallow {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name() == "quotes.request" {
            return Ok(());
        }
        next.run(out).await
    }
}

/// A layer that keeps a request to itself leaves nothing to wait for, so the request reports
/// that it was not sent.
#[tokio::test]
async fn a_request_a_layer_keeps_was_not_sent() -> Result<(), Box<dyn Error>> {
    let app = service!()
        .publish_layer(Swallow)
        .with_broker(MemoryBroker::new(), |b| {
            // The transform puts a second stage above the layer.
            b.include(price)
                .out(Pricing, Request)
                .transform(Stamp)
                .out(Outcomes, Publish)
        });
    assert_eq!(said_by(app).await?, "not taken");
    Ok(())
}

/// The codec of the slot encodes the request and decodes the response; one named at the call takes
/// its place for both.
#[tokio::test]
async fn one_codec_serves_the_request_and_its_response() -> Result<(), Box<dyn Error>> {
    #[subscriber("orders")]
    async fn price_in_cbor(
        order: &Order,
        Out(pricing): Out<impl Requester, Pricing>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let request = QuoteRequest { id: order.id };
        let sending = pricing.message(&request).with_codec(CborCodec).request();
        say(outcomes, words(sending.response().await)).await
    }

    // Everything of the scope speaks CBOR, the slot of the request included.
    let of_the_slot = service!().with_broker_codec(MemoryBroker::new(), CborCodec, |b| {
        b.include(price)
            .out(Pricing, Request)
            .out(Outcomes, Publish)
            .codec(JsonCodec)
            .include(quote)
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    });
    assert_eq!(
        said_in(of_the_slot, CborCodec).await?,
        "Quote { price: 40 }"
    );

    let of_the_call = service!().with_broker_codec(MemoryBroker::new(), CborCodec, |b| {
        b.include(price_in_cbor)
            .out(Pricing, Request)
            .codec(JsonCodec)
            .out(Outcomes, Publish)
            .codec(JsonCodec)
            .include(quote)
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    });
    assert_eq!(
        said_in(of_the_call, CborCodec).await?,
        "Quote { price: 40 }"
    );
    Ok(())
}

/// Headers the request declares, and a destination with a placeholder.
#[tokio::test]
async fn a_request_carries_its_headers_to_a_rendered_address() -> Result<(), Box<dyn Error>> {
    #[derive(Debug, Serialize, Deserialize)]
    struct Terms {
        currency: String,
    }

    #[derive(Debug, Serialize, Deserialize, Outgoing)]
    #[outgoing(name = "quotes.{region}.request", headers = Terms, response = Quote)]
    struct RegionalRequest {
        id: u64,
    }

    #[derive(OutSlot)]
    #[publishes(RegionalRequest)]
    struct Regional;

    #[subscriber("orders")]
    async fn price_in_region(
        order: &Order,
        Out(regional): Out<impl Requester, Regional>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let terms = Terms {
            currency: "EUR".to_owned(),
        };
        let response = regional
            .message(&RegionalRequest { id: order.id })
            .with_headers(&terms)
            .timeout(Duration::from_secs(1))
            .to()
            .region("eu")
            .request()
            .response()
            .await;
        say(outcomes, words(response)).await
    }

    #[subscriber("quotes.eu.request", reply("quotes.unrouted"))]
    async fn quote_eu(request: &RegionalRequest, Headers(terms): Headers<Terms>) -> Quote {
        let rate = if terms.currency == "EUR" { 2 } else { 1 };
        Quote {
            price: request.id * rate,
        }
    }

    let app = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(price_in_region)
            .out(Regional, Request)
            .out(Outcomes, Publish)
            .include(quote_eu)
            .out_reply(Publish)
            .transform(ToRequester)
    });
    assert_eq!(said_by(app).await?, "Quote { price: 8 }");
    Ok(())
}

/// A request that names no destination takes one at the call, and one nobody responds to waits as
/// long as the call says, over the policy.
#[tokio::test(start_paused = true)]
async fn the_time_of_a_request_is_the_calls_then_the_policys() -> Result<(), Box<dyn Error>> {
    #[derive(Debug, Serialize, Outgoing)]
    #[outgoing(response = Quote)]
    struct OpenRequest {
        id: u64,
        #[serde(skip)]
        within: Option<Duration>,
    }

    async fn waited(pricing: &impl Requester, request: &OpenRequest) -> Duration {
        let started = Instant::now();
        let sending = pricing.message(request);
        let timed_out = if let Some(within) = request.within {
            let sending = sending.timeout(within).to("quotes.void").request();
            sending.response().await.is_err()
        } else {
            let sending = sending.to("quotes.void").request();
            sending.response().await.is_err()
        };
        assert!(timed_out, "nobody responds in this test");
        started.elapsed()
    }

    let connected = MemoryBroker::new().connect().await?;
    let by_default = Request.pair(&connected).await?;
    let quick = Request
        .timeout(Duration::from_secs(2))
        .pair(&connected)
        .await?;
    let request = |within| OpenRequest { id: 1, within };
    assert_eq!(
        waited(&by_default, &request(None)).await,
        Duration::from_secs(10)
    );
    assert_eq!(waited(&quick, &request(None)).await, Duration::from_secs(2));
    let half = Duration::from_millis(500);
    assert_eq!(waited(&quick, &request(Some(half))).await, half);
    Ok(())
}

/// Not a quote.
#[derive(Debug, Serialize, Outgoing)]
struct Regret(&'static str);

#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn regret(_request: &QuoteRequest) -> Regret {
    Regret("no price today")
}

/// Every step that can fail has a name of its own.
#[tokio::test]
async fn the_error_names_the_step_that_failed() -> Result<(), Box<dyn Error>> {
    // An object key JSON cannot write.
    #[derive(Debug, Serialize, Outgoing)]
    #[outgoing(name = "quotes.request", response = Quote)]
    struct Unwritable(HashMap<(u8, u8), u8>);

    let connected = MemoryBroker::new().connect().await?;
    let pricing = Request.pair(&connected).await?;

    let unwritable = Unwritable(HashMap::from([((1, 2), 3)]));
    let refused = pricing.message(&unwritable).request().await;
    assert!(matches!(
        refused,
        Err(RequestError::NotSent(PublishError::Encode(_)))
    ));

    connected.shutdown().await?;
    let refused = pricing
        .message(&QuoteRequest { id: 1 })
        .request()
        .response()
        .await;
    assert!(matches!(
        refused,
        Err(RequestError::NotSent(PublishError::Publish { .. }))
    ));

    let app = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            .out(Outcomes, Publish)
            .include(regret)
            .out_reply(Publish)
            .transform(ToRequester)
    });
    assert_eq!(said_by(app).await?, "did not decode");
    Ok(())
}

/// The broker went away while the request waited.
#[tokio::test]
async fn a_request_whose_broker_goes_away_fails() -> Result<(), Box<dyn Error>> {
    let connected = MemoryBroker::new().connect().await?;
    let pricing = Request.pair(&connected).await?;
    let sent = pricing.message(&QuoteRequest { id: 1 }).request().await?;
    connected.shutdown().await?;
    assert!(matches!(
        sent.response().await,
        Err(RequestError::Failed(_))
    ));
    Ok(())
}

/// A request is still a message: a test publishes one to the service that responds, and a
/// response nobody named an address for goes where the mount site says.
#[tokio::test]
async fn a_request_can_be_published() -> Result<(), Box<dyn Error>> {
    let app = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(quote).out_reply(Publish).transform(ToRequester)
    });
    let tb = TestApp::start(app).await?;
    let broker = tb.broker::<MemoryBroker>();
    broker.message(&QuoteRequest { id: 4 }).publish().await?;
    broker
        .published::<Quote>("quotes.unrouted")
        .assert_called_once()
        .with(&Quote { price: 40 });
    Ok(())
}

/// The ready step carries over the address and the correlation id of the request, and leaves a
/// reply alone where the request names neither, an empty address included.
#[test]
fn the_response_goes_to_the_requester() {
    let mut headers = HeaderMap::new();
    headers.insert("reply-to", "inbox.7");
    headers.insert("correlation-id", b"\x00\xff".as_slice());
    let mut response = Outgoing::new("quotes.unrouted", BytesMut::new());
    let cx = PublishContext::from_map("quotes.request", &headers, &());
    PublishTransform::<ForReply<()>, ()>::apply(&ToRequester, &mut response, &mut None, &cx);
    assert_eq!(response.name(), "inbox.7");
    // The id is the requester's own bytes, text or not.
    assert_eq!(
        response.headers().get("correlation-id"),
        Some(b"\x00\xff".as_slice())
    );

    for reply_to in [None, Some(b"".as_slice()), Some(b"\xff\xfe")] {
        let mut headers = HeaderMap::new();
        if let Some(reply_to) = reply_to {
            headers.insert("reply-to", reply_to);
        }
        let mut response = Outgoing::new("quotes.unrouted", BytesMut::new());
        let cx = PublishContext::from_map("quotes.request", &headers, &());
        PublishTransform::<ForReply<()>, ()>::apply(&ToRequester, &mut response, &mut None, &cx);
        assert_eq!(response.name(), "quotes.unrouted");
        assert!(response.headers().is_empty());
    }
}

// ---- a response that is one of several ----

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct NotSold {
    reason: String,
}

/// A response that reads its own bytes.
#[derive(Debug, PartialEq, MessageInfo)]
struct Receipt(Vec<u8>);

impl Deserialized for Receipt {
    type Output<'a> = Self;
    type Error = Infallible;

    fn from_payload(payload: &[u8]) -> Result<Self, Infallible> {
        Ok(Self(payload.to_vec()))
    }
}

impl Input for Receipt {
    type Axis = SoloDeserialized<Self>;
}

/// Bytes a responder sends.
#[derive(Debug, Outgoing, Serialized)]
struct Raw(Vec<u8>);

// The models are read through `Debug` alone.
#[allow(dead_code)]
#[derive(Debug, InMessages)]
#[in_messages(header = "kind")]
enum MarkedResponse {
    #[in_messages(value = "quote")]
    Quote(Quote),
    #[in_messages(value = "not-sold")]
    NotSold(NotSold),
}

// The models are read through `Debug` alone.
#[allow(dead_code)]
#[derive(Debug, InMessages)]
#[in_messages(discriminate = by_first_byte)]
enum SortedResponse {
    Quote(Quote),
    Receipt(Receipt),
}

fn by_first_byte<M: IncomingMessage>(msg: &M) -> Option<SortedResponseKind> {
    match msg.payload().first() {
        Some(b'{') => Some(SortedResponseKind::Quote),
        Some(b'#') => Some(SortedResponseKind::Receipt),
        _ => None,
    }
}

// The models are read through `Debug` alone.
#[allow(dead_code)]
#[derive(Debug, InMessages)]
enum TriedResponse {
    Quote(Quote),
    NotSold(NotSold),
}

// The models are read through `Debug` alone.
#[allow(dead_code)]
#[derive(Debug, InMessages)]
#[in_messages(by_codec)]
enum FramedResponse {
    Quote(Quote),
    NotSold(NotSold),
}

/// JSON behind a tag that names the model.
#[derive(Debug, Clone, Copy, Default)]
struct Tagged;

impl Codec for Tagged {
    type Frame<'a> = u8;

    fn frame<'a>(&'a self, payload: &'a [u8]) -> Result<u8, CodecError> {
        Ok(payload.first().copied().unwrap_or_default())
    }

    fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
        let mut framed = BytesMut::from(b"?".as_slice());
        framed.extend_from_slice(&JsonCodec.encode(value)?);
        Ok(framed)
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        JsonCodec.decode(bytes.get(1..).unwrap_or_default())
    }
}

impl FrameNames<Quote> for Tagged {
    fn names(frame: &u8) -> bool {
        *frame == b'Q'
    }
}

impl FrameNames<NotSold> for Tagged {
    fn names(frame: &u8) -> bool {
        *frame == b'N'
    }
}

/// A service whose request takes `$response` back, and the subscriber that responds with the bytes
///  the payload of the order picks.
macro_rules! reads_as {
    ($response:ty $(, $codec:expr)?) => {{
        #[derive(Debug, Serialize, Deserialize, Outgoing)]
        #[outgoing(name = "quotes.request", response = $response)]
        struct AnyRequest {
            id: u64,
        }

        #[derive(OutSlot)]
        #[publishes(AnyRequest)]
        struct Any;

        #[subscriber("orders")]
        async fn price_any(
            order: &Order,
            Out(any): Out<impl Requester, Any>,
            Out(outcomes): Out<impl Publisher, Outcomes>,
        ) -> HandlerOutcome {
            let request = AnyRequest { id: order.id };
            let sending = any.message(&request).request()$(.codec($codec))?;
            say(outcomes, words(sending.response().await)).await
        }

        move |response: &'static [u8], kind: &'static str| {
            service!().with_broker(MemoryBroker::new(), move |b| {
                b.include(price_any)
                    .out(Any, Request)
                    .out(Outcomes, Publish)
                    .include(subscriber("quotes.request", Fixed { response, kind }).build())
                    .out(DefaultSlot, Publish)
            })
        }
    }};
}

/// Responds to every request with the same bytes, under the header a set reads.
struct Fixed {
    response: &'static [u8],
    kind: &'static str,
}

#[derive(Deserialized)]
struct AnyBytes<'a>(#[allow(dead_code)] &'a [u8]);

impl<Responses> Handle<AnyBytes<'_>, (), Outs<(Responses,)>> for Fixed
where
    Responses: OutEntry<DefaultSlot, Wire: Publisher>,
{
    async fn handle(
        &self,
        _request: &AnyBytes<'_>,
        outs: &Outs<(Responses,)>,
        ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let inbox = ctx.headers().reply_to().ok_or_else(HandlerOutcome::drop)?;
        let mut headers = HeaderMap::new();
        headers.insert("kind", self.kind);
        outs.get(DefaultSlot)
            .message(&Raw(self.response.to_vec()))
            .with_headers(headers)
            .to(inbox.to_owned())
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
    }
}

/// The response is read by the rule of its type: each rule of a message set, and a type that reads
/// its own bytes.
#[tokio::test]
async fn a_response_is_read_by_the_rules_of_an_input() -> Result<(), Box<dyn Error>> {
    const QUOTE: &[u8] = br#"{"price":40}"#;
    const NOT_SOLD: &[u8] = br#"{"reason":"gone"}"#;

    let by_header = reads_as!(MarkedResponse);
    assert_eq!(
        said_by(by_header(QUOTE, "quote")).await?,
        "Quote(Quote { price: 40 })"
    );
    assert_eq!(
        said_by(by_header(NOT_SOLD, "not-sold")).await?,
        r#"NotSold(NotSold { reason: "gone" })"#
    );
    assert_eq!(
        said_by(by_header(QUOTE, "unheard-of")).await?,
        "did not decode"
    );

    let by_function = reads_as!(SortedResponse);
    assert_eq!(
        said_by(by_function(QUOTE, "")).await?,
        "Quote(Quote { price: 40 })"
    );
    assert_eq!(
        said_by(by_function(b"#7", "")).await?,
        "Receipt(Receipt([35, 55]))"
    );

    let left_to_right = reads_as!(TriedResponse);
    assert_eq!(
        said_by(left_to_right(QUOTE, "")).await?,
        "Quote(Quote { price: 40 })"
    );
    assert_eq!(
        said_by(left_to_right(NOT_SOLD, "")).await?,
        r#"NotSold(NotSold { reason: "gone" })"#
    );

    let by_codec = reads_as!(FramedResponse, Tagged);
    assert_eq!(
        said_by(by_codec(br#"Q{"price":40}"#, "")).await?,
        "Quote(Quote { price: 40 })"
    );
    assert_eq!(
        said_by(by_codec(br#"N{"reason":"gone"}"#, "")).await?,
        r#"NotSold(NotSold { reason: "gone" })"#
    );

    let its_own_bytes = reads_as!(Receipt);
    assert_eq!(
        said_by(its_own_bytes(b"\x01\x02", "")).await?,
        "Receipt([1, 2])"
    );
    Ok(())
}

/// A set read by a codec works with the one the mount site reads the responses with, where a
/// hand-written body says which one that is: the slot's own here, as nothing names another.
#[tokio::test]
async fn a_body_that_names_the_codec_of_its_responses_reads_a_framed_response()
-> Result<(), Box<dyn Error>> {
    #[derive(Debug, Serialize, Outgoing)]
    #[outgoing(name = "quotes.request", response = FramedResponse)]
    struct FramedRequest {
        id: u64,
    }

    #[derive(OutSlot)]
    #[publishes(FramedRequest)]
    struct Framed;

    struct Price;

    impl<Requests, Says> Handle<Order, (), Outs<(Requests, Says)>> for Price
    where
        Requests: OutEntry<Framed, Wire: Requester, ResponseCodec = Tagged>,
        Says: OutEntry<Outcomes, Wire: Publisher>,
    {
        async fn handle(
            &self,
            order: &Order,
            outs: &Outs<(Requests, Says)>,
            _ctx: &mut Context<'_>,
        ) -> Result<(), HandlerOutcome> {
            let request = FramedRequest { id: order.id };
            let response = outs
                .get(Framed)
                .message(&request)
                .request()
                .response()
                .await;
            let said = outs.get(Outcomes).message(&words(response)).publish().await;
            said.map_err(|_| HandlerOutcome::retry())
        }
    }

    let app = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber("orders", Price).build())
            .out(Framed, Request)
            .codec(Tagged)
            .out(Outcomes, Publish)
            .include(
                subscriber(
                    "quotes.request",
                    Fixed {
                        response: br#"Q{"price":40}"#,
                        kind: "",
                    },
                )
                .build(),
            )
            .out(DefaultSlot, Publish)
    });
    assert_eq!(said_by(app).await?, "Quote(Quote { price: 40 })");
    Ok(())
}

// ---- a codec for the response alone ----

/// Sends a request in JSON, reads a response in CBOR, and names the codec of the response in one of
/// the places it can be named.
#[subscriber("orders")]
async fn price_in_cbor(
    order: &Order,
    Out(pricing): Out<impl Requester, Pricing>,
    Out(outcomes): Out<impl Publisher, Outcomes>,
) -> HandlerOutcome {
    let request = QuoteRequest { id: order.id };
    let sending = pricing.message(&request).request();
    let response = match order.id {
        1 => sending.codec(CborCodec).response().await,
        2 => match sending.codec(CborCodec).await {
            Ok(sent) => sent.response().await,
            Err(err) => Err(err),
        },
        3 => match sending.await {
            Ok(sent) => sent.codec(CborCodec).response().await,
            Err(err) => Err(err),
        },
        // The last one named reads the response.
        4 => match sending.codec(JsonCodec).codec(CborCodec).await {
            Ok(sent) => sent.response().await,
            Err(err) => Err(err),
        },
        5 => match sending.codec(JsonCodec).await {
            Ok(sent) => sent.codec(CborCodec).response().await,
            Err(err) => Err(err),
        },
        _ => sending.response().await,
    };
    say(outcomes, words(response)).await
}

/// A responder that reads JSON and responds in CBOR. The codec of the response is named after the
/// request, and the request keeps the codec of its slot.
#[tokio::test]
async fn a_response_in_another_format_has_a_codec_of_its_own() -> Result<(), Box<dyn Error>> {
    let app = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(price_in_cbor)
            .out(Pricing, Request)
            .out(Outcomes, Publish)
            .include(quote)
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    });
    let tb = TestApp::start(app).await?;
    let broker = tb.broker::<MemoryBroker>();
    for id in 1..=6 {
        broker.message(&Order { id }).publish().await?;
    }

    let mut said: Vec<_> = (1..=5)
        .map(|id| Said(format!("Quote {{ price: {} }}", id * 10)))
        .collect();
    // Nothing named: the codec of the request reads the response, and it is not JSON.
    said.push(Said("did not decode".to_owned()));
    assert_eq!(tb.out::<Outcomes>().decoded_as::<Said>().decoded(), said);
    // Every request went out in the codec of its slot.
    let sent: Vec<_> = (1..=6).map(|id| QuoteRequest { id }).collect();
    assert_eq!(
        tb.out::<Pricing>().decoded_as::<QuoteRequest>().decoded(),
        sent
    );
    Ok(())
}

/// A codec named for the request gives way to the one named for its response.
#[tokio::test]
async fn the_codec_of_the_response_stands_beside_the_one_of_the_request()
-> Result<(), Box<dyn Error>> {
    #[subscriber("orders")]
    async fn price_across(
        order: &Order,
        Out(pricing): Out<impl Requester, Pricing>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let request = QuoteRequest { id: order.id };
        let sending = pricing.message(&request).with_codec(CborCodec).request();
        say(outcomes, words(sending.codec(JsonCodec).response().await)).await
    }

    // The subscribers of this scope read CBOR.
    let app = service!().with_broker_codec(MemoryBroker::new(), CborCodec, |b| {
        b.include(price_across)
            .out(Pricing, Request)
            .out(Outcomes, Publish)
            .include(quote)
            .out_reply(Publish)
            .codec(JsonCodec)
            .transform(ToRequester)
    });
    assert_eq!(said_in(app, CborCodec).await?, "Quote { price: 40 }");
    Ok(())
}

/// A set whose variant the codec tells takes the one named for the response, in a body that
/// does not know the codec of its slot.
#[tokio::test]
async fn a_set_read_by_a_codec_takes_the_one_of_the_response() -> Result<(), Box<dyn Error>> {
    #[derive(Debug, Serialize, Outgoing)]
    #[outgoing(name = "quotes.request", response = FramedResponse)]
    struct FramedRequest {
        id: u64,
    }

    #[derive(OutSlot)]
    #[publishes(FramedRequest)]
    struct Framed;

    #[subscriber("orders")]
    async fn price_framed(
        order: &Order,
        Out(framed): Out<impl Requester, Framed>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let request = FramedRequest { id: order.id };
        let sending = framed.message(&request).request().codec(Tagged);
        say(outcomes, words(sending.response().await)).await
    }

    let service = |response: &'static [u8]| {
        service!().with_broker(MemoryBroker::new(), move |b| {
            b.include(price_framed)
                .out(Framed, Request)
                .out(Outcomes, Publish)
                .include(subscriber("quotes.request", Fixed { response, kind: "" }).build())
                .out(DefaultSlot, Publish)
        })
    };
    assert_eq!(
        said_by(service(br#"Q{"price":40}"#)).await?,
        "Quote(Quote { price: 40 })"
    );
    assert_eq!(
        said_by(service(br#"N{"reason":"gone"}"#)).await?,
        r#"NotSold(NotSold { reason: "gone" })"#
    );
    Ok(())
}

/// The mount site reads the responses in CBOR, and one request names another codec for its own.
#[tokio::test]
async fn the_mount_site_names_the_codec_of_the_responses() -> Result<(), Box<dyn Error>> {
    #[subscriber("orders")]
    async fn price_wherever(
        order: &Order,
        Out(pricing): Out<impl Requester, Pricing>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let request = QuoteRequest { id: order.id };
        let response = match order.id {
            1 => pricing.message(&request).request().response().await,
            2 => match pricing.message(&request).request().await {
                Ok(sent) => sent.response().await,
                Err(err) => Err(err),
            },
            // The codec of this request is its own, and the mount site still reads the response.
            3 => {
                let sending = pricing.message(&request).with_codec(JsonCodec).request();
                sending.response().await
            }
            // The call wins over the mount site.
            _ => {
                let sending = pricing.message(&request).request().codec(JsonCodec);
                sending.response().await
            }
        };
        say(outcomes, words(response)).await
    }

    /// Puts four orders through `app`, which reads the responses in CBOR.
    async fn reads_cbor(app: impl App) -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app).await?;
        let broker = tb.broker::<MemoryBroker>();
        for id in 1..=4 {
            broker.message(&Order { id }).publish().await?;
        }
        let said: Vec<_> = tb.out::<Outcomes>().decoded_as::<Said>().decoded();
        let quote = |price: u64| Said(format!("Quote {{ price: {price} }}"));
        assert_eq!(said[..3], [quote(10), quote(20), quote(30)]);
        assert_eq!(said[3..], [Said("did not decode".to_owned())]);
        // The requests keep the codec of the slot.
        let sent = tb.out::<Pricing>().decoded_as::<QuoteRequest>().decoded();
        assert_eq!(sent, [1, 2, 3, 4].map(|id| QuoteRequest { id }));
        tb.shutdown().await?;
        Ok(())
    }

    /// The service that responds, in CBOR.
    fn quotes() -> impl RouterDef<MemoryBroker> {
        Router::new()
            .include(quote)
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
            .build()
    }

    // On a scope, before the codec of the slot.
    reads_cbor(service!().with_broker(MemoryBroker::new(), |b| {
        b.include_router(quotes())
            .include(price_wherever)
            .out(Pricing, Request)
            .response_codec(CborCodec)
            .codec(JsonCodec)
            .out(Outcomes, Publish)
    }))
    .await?;
    // On a router, after it.
    let orders = Router::new()
        .include(price_wherever)
        .out(Outcomes, Publish)
        .out(Pricing, Request)
        .codec(JsonCodec)
        .response_codec(CborCodec)
        .build();
    reads_cbor(service!().with_broker(MemoryBroker::new(), |b| {
        b.include_router(quotes()).include_router(orders)
    }))
    .await?;
    // Under a transform, a publish layer and a retry position, beside the default codec.
    let layered = service!().publish_layer(Envelope);
    reads_cbor(layered.with_broker(MemoryBroker::new(), |b| {
        b.include_router(quotes())
            .include(price_wherever)
            .max_attempts(nonzero!(3))
            .out_retry(Publish)
            .out(Pricing, Request)
            .response_codec(CborCodec)
            .transform(Stamp)
            .out(Outcomes, Publish)
    }))
    .await
}

/// A handler that names the codec of its responses in the type of the slot reads a set
/// through that codec, and says nothing at the call.
#[tokio::test]
async fn a_handler_names_the_codec_of_its_responses_in_the_slot() -> Result<(), Box<dyn Error>> {
    #[derive(Debug, Serialize, Deserialize, Outgoing)]
    #[outgoing(name = "quotes.request", response = FramedResponse)]
    struct FramedRequest {
        id: u64,
    }

    #[derive(OutSlot)]
    #[publishes(FramedRequest)]
    struct Framed;

    #[subscriber("orders")]
    async fn price_framed(
        order: &Order,
        Out(framed): Out<impl Requester<Tagged>, Framed>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let request = FramedRequest { id: order.id };
        let response = if order.id == 4 {
            framed.message(&request).request().response().await
        } else {
            // One request may still name its own.
            let sending = framed.message(&request).request().codec(Untagged);
            sending.response().await
        };
        say(outcomes, words(response)).await
    }

    /// JSON with no tag: every frame is a quote.
    #[derive(Clone)]
    struct Untagged;

    impl Codec for Untagged {
        type Frame<'a> = ();

        fn frame<'a>(&'a self, _payload: &'a [u8]) -> Result<(), CodecError> {
            Ok(())
        }

        fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
            JsonCodec.encode(value)
        }

        fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
            JsonCodec.decode(bytes)
        }
    }

    impl FrameNames<Quote> for Untagged {
        fn names((): &()) -> bool {
            true
        }
    }

    impl FrameNames<NotSold> for Untagged {
        fn names((): &()) -> bool {
            false
        }
    }

    let responding = |response: &'static [u8]| {
        service!().with_broker(MemoryBroker::new(), move |b| {
            b.include(price_framed)
                .out(Framed, Request)
                .response_codec(Tagged)
                .out(Outcomes, Publish)
                .include(subscriber("quotes.request", Fixed { response, kind: "" }).build())
                .out(DefaultSlot, Publish)
        })
    };
    assert_eq!(
        said_by(responding(br#"N{"reason":"gone"}"#)).await?,
        r#"NotSold(NotSold { reason: "gone" })"#
    );
    let tb = TestApp::start(responding(br#"{"price":40}"#)).await?;
    let broker = tb.broker::<MemoryBroker>();
    broker.message(&Order { id: 5 }).publish().await?;
    let said = tb.out::<Outcomes>().decoded_as::<Said>().decoded();
    assert_eq!(said, [Said("Quote(Quote { price: 40 })".to_owned())]);

    // The codec of the slot is the one of its responses where nothing names another.
    let own = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(price_framed)
            .out(Framed, Request)
            .codec(Tagged)
            .out(Outcomes, Publish)
            .include(
                subscriber(
                    "quotes.request",
                    Fixed {
                        response: br#"Q{"price":40}"#,
                        kind: "",
                    },
                )
                .build(),
            )
            .out(DefaultSlot, Publish)
    });
    assert_eq!(said_by(own).await?, "Quote(Quote { price: 40 })");
    Ok(())
}

/// The step follows a rendered address too.
#[tokio::test]
async fn a_request_to_a_rendered_address_takes_a_codec_for_its_response()
-> Result<(), Box<dyn Error>> {
    #[derive(Debug, Serialize, Deserialize, Outgoing)]
    #[outgoing(name = "quotes.{region}", response = Quote)]
    struct RegionRequest {
        id: u64,
    }

    #[derive(OutSlot)]
    #[publishes(RegionRequest)]
    struct Regional;

    #[subscriber("orders")]
    async fn price_in_region(
        order: &Order,
        Out(regional): Out<impl Requester, Regional>,
        Out(outcomes): Out<impl Publisher, Outcomes>,
    ) -> HandlerOutcome {
        let request = RegionRequest { id: order.id };
        let sending = regional.message(&request).to().region("eu").request();
        say(outcomes, words(sending.codec(CborCodec).response().await)).await
    }

    #[subscriber("quotes.eu", reply("quotes.unrouted"))]
    async fn quote_eu(request: &RegionRequest) -> Quote {
        Quote {
            price: request.id * 2,
        }
    }

    let app = service!().with_broker(MemoryBroker::new(), |b| {
        b.include(price_in_region)
            .out(Regional, Request)
            .out(Outcomes, Publish)
            .include(quote_eu)
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    });
    assert_eq!(said_by(app).await?, "Quote { price: 8 }");
    Ok(())
}

// ---- the settlement of a response ----

/// How a response was settled.
type Settled = Arc<Mutex<Vec<&'static str>>>;

fn note<T>(log: &Mutex<Vec<T>>, entry: T) {
    log.lock().expect("no holder panics").push(entry);
}

fn noted<T: Clone>(log: &Mutex<Vec<T>>) -> Vec<T> {
    log.lock().expect("no holder panics").clone()
}

/// A requester that responds to every request itself, with a delivery that notes its settlement.
#[derive(Clone)]
struct Noting {
    inner: MemoryRequester,
    response: &'static [u8],
    settled: Settled,
    refuses: bool,
    sent: Arc<Mutex<Vec<HeaderMap>>>,
    stamp: HeaderMap,
}

struct NotedResponse {
    from: Noting,
    headers: HeaderMap,
}

impl IncomingMessage for NotedResponse {
    fn payload(&self) -> &[u8] {
        self.from.response
    }

    fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

impl NotedResponse {
    fn settle(self, how: &'static str) -> Result<(), AckError> {
        note(&self.from.settled, how);
        if self.from.refuses {
            return Err(AckError::Timeout);
        }
        Ok(())
    }
}

impl Settle for NotedResponse {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        ready(self.settle("ack"))
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        ready(self.settle(if requeue { "requeue" } else { "drop" }))
    }
}

impl PendingResponse for NotedResponse {
    type Response = Self;
    type Error = MemoryRequestError;

    fn wait(self) -> impl Future<Output = Result<Self, NoResponse<MemoryRequestError>>> {
        ready(Ok(self))
    }

    fn time_left(&self) -> Duration {
        Duration::ZERO
    }
}

impl Publisher for Noting {
    type Payload = Take;
    type Error = MemoryRequestError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Take>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, MemoryRequestError, Take> {
        self.inner.send(msg, options, by).await
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        Some(&self.stamp)
    }
}

impl Requester for Noting {
    type Pending = NotedResponse;

    fn send_request(
        &self,
        msg: OutgoingFor<'_, Take>,
        _options: Option<&()>,
        _timeout: Option<Duration>,
        _by: FromFramework,
    ) -> impl Future<Output = Result<NotedResponse, MemoryRequestError>> {
        note(&self.sent, msg.headers().clone());
        ready(Ok(NotedResponse {
            from: self.clone(),
            headers: HeaderMap::new(),
        }))
    }
}

fn noting(response: &'static [u8], refuses: bool) -> Noting {
    let mut stamp = HeaderMap::new();
    stamp.insert("x-service", "orders");
    Noting {
        inner: MemoryBroker::new().requester(),
        response,
        settled: Settled::default(),
        refuses,
        sent: Arc::default(),
        stamp,
    }
}

/// The constant headers of the publisher go out with a request as they do with a publish, under
/// the ones the call names.
#[tokio::test]
async fn a_request_carries_the_headers_of_its_publisher() -> Result<(), Box<dyn Error>> {
    let pricing = noting(br#"{"price":40}"#, false);
    let mut call = HeaderMap::new();
    call.insert("x-order", "4");
    let request = QuoteRequest { id: 4 };
    let sending = pricing.message(&request).with_headers(call).request();
    assert_eq!(sending.response().await?, Quote { price: 40 });

    let sent = noted(&pricing.sent);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].get_str("x-service"), Some("orders"));
    assert_eq!(sent[0].get_str("x-order"), Some("4"));
    Ok(())
}

/// The framework settles the response: acknowledged when it reads, dropped when it does not. The
/// service has the response even where the broker refuses the settlement.
#[tokio::test]
async fn a_response_is_settled_for_the_service() {
    for (response, refuses, settled) in [
        (br#"{"price":40}"#.as_slice(), false, "ack"),
        (br#"{"price":40}"#.as_slice(), true, "ack"),
        (b"gibberish".as_slice(), false, "drop"),
    ] {
        let pricing = noting(response, refuses);
        let quote = pricing
            .message(&QuoteRequest { id: 4 })
            .request()
            .response()
            .await;
        assert_eq!(quote.is_ok(), settled == "ack", "{quote:?}");
        assert_eq!(noted(&pricing.settled), [settled]);
    }
}

/// A publisher with places of its own sends requests as the one it wraps does, waiting as long as
/// the call says, and the values between the steps say what they are and no more.
#[tokio::test(start_paused = true)]
async fn a_publisher_with_places_of_its_own_sends_requests() -> Result<(), Box<dyn Error>> {
    let pricing = MemoryBroker::new().requester().refusal_capacity::<1>();
    let request = QuoteRequest { id: 4 };
    let sending = pricing
        .message(&request)
        .timeout(Duration::from_millis(70))
        .request();
    assert_eq!(format!("{sending:?}"), "Request { .. }");
    let sent = sending.await?;
    assert_eq!(format!("{sent:?}"), "SentRequest { .. }");
    let started = Instant::now();
    let response = sent.response().await;
    assert!(
        matches!(response, Err(RequestError::TimedOut)),
        "{response:?}"
    );
    assert_eq!(started.elapsed(), Duration::from_millis(70));
    Ok(())
}
