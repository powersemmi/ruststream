//! The service of `examples/response_codec.rs` written without the `macros` feature.
//!
//! ```text
//! cargo test --example manual_response_codec --no-default-features \
//!     --features testing,memory,json,cbor,tokio
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::convert::Infallible;
use std::future::ready;

use ruststream::codec::{CborCodec, Codec, CodecError, FrameNames, JsonCodec};
use ruststream::memory::prelude::*;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// A message with its destination and no headers, what `#[derive(Outgoing)]` writes.
macro_rules! message {
    ($name:ident { $($field:ident: $ty:ty),* }, $form:ty, $destination:literal) => {
        #[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
        struct $name {
            $($field: $ty),*
        }

        impl OutgoingDestination for $name {
            type Form = $form;

            const DESTINATION: &'static str = $destination;
        }

        impl MessageHeaders for $name {
            type Contract = NoHeaders;
        }
    };
}

message!(Order { id: u64 }, CallerName, "");
message!(
    Priced {
        id: u64,
        price: u64
    },
    FixedName,
    "orders.priced"
);
message!(QuoteRequest { id: u64 }, FixedName, "quotes.request");
message!(Quote { price: u64 }, CallerName, "");
message!(StockRequest { id: u64 }, FixedName, "stock.request");

impl MessageResponse for QuoteRequest {
    type Response = Quote;
}

struct Pricing;

impl OutSlot for Pricing {
    const NAME: &'static str = "Pricing";
    type Destination = Reads;
}

impl PublishedThrough<Pricing> for QuoteRequest {}
impl PublishedThrough<Pricing> for Priced {}

// --8<-- [start:mount]
struct Price;

impl<P> Handle<Order, (), Outs<(P,)>> for Price
where
    P: OutEntry<Pricing, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let pricing = outs.get(Pricing);
        let request = QuoteRequest { id: order.id };
        let response = pricing.message(&request).request().response().await;
        let quote = response.map_err(|_| HandlerOutcome::retry())?;
        let priced = Priced {
            id: order.id,
            price: quote.price,
        };
        pricing
            .message(&priced)
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber("orders", Price).build())
            .out(Pricing, Request)
            // What leaves through the slot, and the responses that come back.
            .codec(JsonCodec)
            .response_codec(CborCodec)
            .include(
                subscriber("quotes.request", QuotePrice)
                    .reply()
                    .to("quotes.unrouted")
                    .build(),
            )
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    })
}
// --8<-- [end:mount]

/// The service that responds, in CBOR.
struct QuotePrice;

impl Handle<QuoteRequest, Quote> for QuotePrice {
    fn handle(
        &self,
        request: &QuoteRequest,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Quote, HandlerOutcome>> {
        ready(Ok(Quote {
            price: request.id * 10,
        }))
    }
}

// --8<-- [start:call]
struct PriceLegacy;

impl<P> Handle<Order, (), Outs<(P,)>> for PriceLegacy
where
    P: OutEntry<Pricing, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let request = QuoteRequest { id: order.id };
        // This one response is in CBOR, whatever the mount site says.
        let sending = outs
            .get(Pricing)
            .message(&request)
            .request()
            .codec(CborCodec);
        let response = sending.response().await;
        let quote = response.map_err(|_| HandlerOutcome::retry())?;
        tracing::info!(order.id, quote.price, "priced");
        Ok(())
    }
}
// --8<-- [end:call]

/// The record a response of the stock service is, as its first byte says.
struct Record(Option<&'static str>);

/// The responses of the stock service: JSON behind a byte that says which record it is.
#[derive(Debug, Clone, Copy)]
struct Registry;

impl Codec for Registry {
    type Frame<'a> = Record;

    fn frame<'a>(&'a self, payload: &'a [u8]) -> Result<Self::Frame<'a>, CodecError> {
        Ok(Record(match payload.first() {
            Some(1) => Some("InStock"),
            Some(2) => Some("SoldOut"),
            _ => None,
        }))
    }

    fn encode<T: Serialize>(&self, _value: &T) -> Result<BytesMut, CodecError> {
        Err(CodecError::Encode("the registry codec only reads".into()))
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        JsonCodec.decode(bytes.get(1..).unwrap_or_default())
    }
}

impl<Model: MessageInfo> FrameNames<Model> for Registry {
    fn names(frame: &Record) -> bool {
        frame.0 == Some(Model::NAME)
    }
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct InStock {
    left: u32,
}

impl MessageInfo for InStock {
    const NAME: &'static str = "InStock";
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct SoldOut {
    back_in_days: u32,
}

impl MessageInfo for SoldOut {
    const NAME: &'static str = "SoldOut";
}

// --8<-- [start:by_codec]
/// The frame of the codec names the variant.
#[derive(Debug)]
enum Stock {
    InStock(InStock),
    SoldOut(SoldOut),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StockKind {
    InStock,
    SoldOut,
}

impl<DecodeCodec> InMessages<DecodeCodec> for Stock
where
    DecodeCodec: FrameNames<InStock> + FrameNames<SoldOut>,
{
    type Kind = StockKind;

    fn decode<M: IncomingMessage>(codec: &DecodeCodec, msg: &M) -> Result<Self, CodecError> {
        let payload = msg.payload();
        let frame = codec.frame(payload)?;
        if <DecodeCodec as FrameNames<InStock>>::names(&frame) {
            <InStock as InVariant<Self>>::decode_variant(codec, payload).map(Self::InStock)
        } else if <DecodeCodec as FrameNames<SoldOut>>::names(&frame) {
            <SoldOut as InVariant<Self>>::decode_variant(codec, payload).map(Self::SoldOut)
        } else {
            Err(CodecError::Decode("the frame names no response".into()))
        }
    }

    fn incoming() -> Vec<IncomingMessageMetadata> {
        vec![
            <InStock as InVariant<Self>>::describe(),
            <SoldOut as InVariant<Self>>::describe(),
        ]
    }
}

impl Input for Stock {
    type Axis = SoloSet<Self>;
}

impl MessageResponse for StockRequest {
    type Response = Stock;
}

struct Warehouse;

impl OutSlot for Warehouse {
    const NAME: &'static str = "Warehouse";
    type Destination = Reads;
}

impl PublishedThrough<Warehouse> for StockRequest {}

/// The slot's entry says which codec reads the responses, and the mount site has to name it.
struct Reserve;

impl<W> Handle<Order, (), Outs<(W,)>> for Reserve
where
    W: OutEntry<Warehouse, Wire: Requester, ResponseCodec = Registry>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(W,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let request = StockRequest { id: order.id };
        let sending = outs.get(Warehouse).message(&request).request();
        match sending.response().await {
            Ok(Stock::InStock(stock)) => {
                tracing::info!(order.id, stock.left, "reserved");
                Ok(())
            }
            Ok(Stock::SoldOut(sold_out)) => {
                tracing::info!(order.id, sold_out.back_in_days, "sold out");
                Err(HandlerOutcome::drop())
            }
            Err(_) => Err(HandlerOutcome::retry()),
        }
    }
}

fn stock() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(subscriber("orders.stock", Reserve).build())
        .out(Warehouse, Request)
        .response_codec(Registry)
        .build()
}
// --8<-- [end:by_codec]

/// A record of the stock service, framed.
struct Framed(Vec<u8>);

impl OutgoingDestination for Framed {
    type Form = CallerName;
}

impl MessageHeaders for Framed {
    type Contract = NoHeaders;
}

impl Serialized for Framed {
    type Error = Infallible;

    fn wire_bytes(&self, _buf: &mut BytesMut) -> Result<WireBytes<'_>, Infallible> {
        Ok(WireBytes::Own(&self.0))
    }
}

impl MessageWire for Framed {
    type Wire = SerializedWire;
}

struct Responses;

impl OutSlot for Responses {
    const NAME: &'static str = "Responses";
    type Destination = Reads;
}

impl PublishedThrough<Responses> for Framed {}

struct CheckStock;

impl<A> Handle<StockRequest, (), Outs<(A,)>> for CheckStock
where
    A: OutEntry<Responses, Wire: Publisher>,
{
    async fn handle(
        &self,
        request: &StockRequest,
        outs: &Outs<(A,)>,
        ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let inbox = ctx.headers().reply_to().ok_or_else(HandlerOutcome::drop)?;
        let record: &[u8] = if request.id < 10 {
            b"\x01{\"left\":3}"
        } else {
            b"\x02{\"back_in_days\":5}"
        };
        outs.get(Responses)
            .message(&Framed(record.to_vec()))
            .to(inbox.to_owned())
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())
    }
}

/// The app with every handler of this file.
fn full_app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include_router(stock())
            .include(subscriber("stock.request", CheckStock).build())
            .out(Responses, Publish)
            .include(subscriber("orders.legacy", PriceLegacy).build())
            .out(Pricing, Request)
            .include(
                subscriber("quotes.request", QuotePrice)
                    .reply()
                    .to("quotes.unrouted")
                    .build(),
            )
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    })
}

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Order, Priced, Pricing, QuoteRequest, app, full_app};

    #[tokio::test]
    async fn the_request_leaves_in_json_and_the_response_comes_in_cbor()
    -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 4 })
            .to("orders")
            .publish()
            .await?;

        // The codec of the slot, JSON, is what the request is read back with.
        assert_eq!(
            tb.out::<Pricing>()
                .decoded_as::<QuoteRequest>()
                .decoded()
                .first(),
            Some(&QuoteRequest { id: 4 }),
        );
        tb.broker::<MemoryBroker>()
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn one_request_names_the_codec_of_its_response() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(full_app()).await?;
        tb.broker::<MemoryBroker>()
            .message(&Order { id: 4 })
            .to("orders.legacy")
            .publish()
            .await?;

        tb.broker::<MemoryBroker>()
            .subscriber("orders.legacy")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn the_codec_tells_the_responses_apart() -> Result<(), Box<dyn Error>> {
        for (id, outcome) in [(4, HandlerOutcome::ack()), (14, HandlerOutcome::drop())] {
            let tb = TestApp::start(full_app()).await?;
            tb.broker::<MemoryBroker>()
                .message(&Order { id })
                .to("orders.stock")
                .publish()
                .await?;

            tb.broker::<MemoryBroker>()
                .subscriber("orders.stock")
                .assert_called_once()
                .settled(outcome);
            tb.shutdown().await?;
        }
        Ok(())
    }
}
