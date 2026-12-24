//! The codec of the responses: a service that sends its requests in JSON and gets the
//! responses in another format. The mount site names the codec, or one request does, or the handler
//! does in the type of its slot. The scenarios are tests.
//!
//! ```text
//! cargo test --example response_codec --features testing,macros,memory,json,cbor
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use ruststream::codec::{CborCodec, Codec, CodecError, FrameNames, JsonCodec};
use ruststream::memory::prelude::*;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Order {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.priced")]
struct Priced {
    id: u64,
    price: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "quotes.request", response = Quote)]
struct QuoteRequest {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Quote {
    price: u64,
}

#[derive(OutSlot)]
#[publishes(QuoteRequest, Priced)]
struct Pricing;

// --8<-- [start:mount]
#[subscriber("orders")]
async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let request = QuoteRequest { id: order.id };
    let Ok(quote) = pricing.message(&request).request().response().await else {
        return HandlerOutcome::retry();
    };
    let priced = Priced {
        id: order.id,
        price: quote.price,
    };
    if pricing.message(&priced).publish().await.is_err() {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(price)
            .out(Pricing, Request)
            // What leaves through the slot, and the responses that come back.
            .codec(JsonCodec)
            .response_codec(CborCodec)
            .include(quote_price)
            .out_reply(Publish)
            .codec(CborCodec)
            .transform(ToRequester)
    })
}
// --8<-- [end:mount]

/// The service that responds, in CBOR.
#[subscriber("quotes.request", reply("quotes.unrouted"))]
async fn quote_price(request: &QuoteRequest) -> Quote {
    Quote {
        price: request.id * 10,
    }
}

// --8<-- [start:call]
#[subscriber("orders.legacy")]
async fn price_legacy(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    let request = QuoteRequest { id: order.id };
    // This one response is in CBOR, whatever the mount site says.
    let sending = pricing.message(&request).request().codec(CborCodec);
    let Ok(quote) = sending.response().await else {
        return HandlerOutcome::retry();
    };
    tracing::info!(order.id, quote.price, "priced");
    HandlerOutcome::ack()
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

#[derive(Debug, PartialEq, Deserialize, Serialize, MessageInfo)]
struct InStock {
    left: u32,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, MessageInfo)]
struct SoldOut {
    back_in_days: u32,
}

// --8<-- [start:by_codec]
/// The frame of the codec names the variant.
#[derive(Debug, InMessages)]
#[in_messages(by_codec)]
enum Stock {
    InStock(InStock),
    SoldOut(SoldOut),
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "stock.request", response = Stock)]
struct StockRequest {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(StockRequest)]
struct Warehouse;

/// The slot's type says which codec reads the responses, and the mount site has to name it.
#[subscriber("orders.stock")]
async fn reserve(
    order: &Order,
    Out(warehouse): Out<impl Requester<Registry>, Warehouse>,
) -> HandlerOutcome {
    let request = StockRequest { id: order.id };
    match warehouse.message(&request).request().response().await {
        Ok(Stock::InStock(stock)) => {
            tracing::info!(order.id, stock.left, "reserved");
            HandlerOutcome::ack()
        }
        Ok(Stock::SoldOut(sold_out)) => {
            tracing::info!(order.id, sold_out.back_in_days, "sold out");
            HandlerOutcome::drop()
        }
        Err(_) => HandlerOutcome::retry(),
    }
}

fn stock() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(reserve)
        .out(Warehouse, Request)
        .response_codec(Registry)
        .build()
}
// --8<-- [end:by_codec]

/// A record of the stock service, framed.
#[derive(Outgoing, Serialized)]
struct Framed(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Framed)]
struct Responses;

#[subscriber("stock.request")]
async fn check_stock(
    request: &StockRequest,
    ctx: &mut Context<'_>,
    Out(responses): Out<impl Publisher, Responses>,
) -> HandlerOutcome {
    let Some(inbox) = ctx.headers().reply_to().map(str::to_owned) else {
        return HandlerOutcome::drop();
    };
    let record: &[u8] = if request.id < 10 {
        b"\x01{\"left\":3}"
    } else {
        b"\x02{\"back_in_days\":5}"
    };
    let response = Framed(record.to_vec());
    if responses
        .message(&response)
        .to(inbox)
        .publish()
        .await
        .is_err()
    {
        return HandlerOutcome::retry();
    }
    HandlerOutcome::ack()
}

/// The app with every handler of this file.
fn full_app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include_router(stock())
            .include(check_stock)
            .out(Responses, Publish)
            .include(price_legacy)
            .out(Pricing, Request)
            .include(quote_price)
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
