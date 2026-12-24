//! The service of `examples/requester.rs` written without the `macros` feature.
//!
//! ```text
//! cargo test --example manual_requester --no-default-features --features testing,memory,json,tokio
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::future::ready;
use std::time::Duration;

use ruststream::codec::{Codec, CodecError};
use ruststream::memory::prelude::*;
use ruststream::runtime::RequestError;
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
message!(Waiting { id: u64 }, FixedName, "orders.waiting");
message!(
    Priced {
        id: u64,
        price: u64
    },
    FixedName,
    "orders.priced"
);
message!(Quote { price: u64 }, CallerName, "");
message!(AskStock { id: u64 }, FixedName, "stock.ask");
message!(NothingLeft { back_in_days: u32 }, CallerName, "");

// --8<-- [start:question]
#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct Ask {
    id: u64,
}

impl OutgoingDestination for Ask {
    type Form = FixedName;

    const DESTINATION: &'static str = "quotes.ask";
}

impl MessageHeaders for Ask {
    type Contract = NoHeaders;
}

/// The question names the type of its answer.
impl MessageResponse for Ask {
    type Response = Quote;
}
// --8<-- [end:question]

struct Pricing;

impl OutSlot for Pricing {
    const NAME: &'static str = "Pricing";
    type Destination = Reads;
}

impl PublishedThrough<Pricing> for Ask {}
impl PublishedThrough<Pricing> for Waiting {}
impl PublishedThrough<Pricing> for Priced {}
impl PublishedThrough<Pricing> for AskStock {}

// --8<-- [start:requester]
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
        let quote = pricing
            .message(&Ask { id: order.id })
            .request()
            .response()
            .await
            .map_err(|err| match err {
                // Nobody answered: the quote service may be back by the next attempt.
                RequestError::NotSent(_) | RequestError::TimedOut => HandlerOutcome::retry(),
                // The answer is not a quote, and the next one would not be either.
                _ => HandlerOutcome::drop(),
            })?;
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
// --8<-- [end:requester]

// --8<-- [start:between]
struct PriceLater;

impl<P> Handle<Order, (), Outs<(P,)>> for PriceLater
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
        // The question is sent here, and waits two seconds for its answer.
        let asked = pricing
            .message(&Ask { id: order.id })
            .timeout(Duration::from_secs(2))
            .request()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
        // The handler goes on while the answer is on its way.
        pricing
            .message(&Waiting { id: order.id })
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
        // An answer that came in the meantime waits in the sent question.
        let quote = asked
            .response()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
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
// --8<-- [end:between]

// --8<-- [start:enum]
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

/// One of two answers: the first variant that decodes.
#[derive(Debug)]
enum Stock {
    InStock(InStock),
    SoldOut(SoldOut),
}

// The rule below tries the models in turn and names no kind.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StockKind {
    InStock,
    SoldOut,
}

impl<DecodeCodec: Codec> InMessages<DecodeCodec> for Stock {
    type Kind = StockKind;

    fn decode<M: IncomingMessage>(codec: &DecodeCodec, msg: &M) -> Result<Self, CodecError> {
        let payload = msg.payload();
        <InStock as InVariant<Self>>::decode_variant(codec, payload)
            .map(Self::InStock)
            .or_else(|_| {
                <SoldOut as InVariant<Self>>::decode_variant(codec, payload).map(Self::SoldOut)
            })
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

impl MessageResponse for AskStock {
    type Response = Stock;
}

struct Reserve;

impl<P> Handle<Order, (), Outs<(P,)>> for Reserve
where
    P: OutEntry<Pricing, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(P,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let ask = AskStock { id: order.id };
        let question = outs.get(Pricing).message(&ask).request();
        match question.response().await {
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
// --8<-- [end:enum]

struct CheckStock;

impl Handle<AskStock, NothingLeft> for CheckStock {
    fn handle(
        &self,
        ask: &AskStock,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<NothingLeft, HandlerOutcome>> {
        tracing::info!(ask.id, "nothing left");
        ready(Ok(NothingLeft { back_in_days: 3 }))
    }
}

// --8<-- [start:responder]
/// Returns the answer and nothing else.
struct QuotePrice;

impl Handle<Ask, Quote> for QuotePrice {
    fn handle(
        &self,
        ask: &Ask,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Quote, HandlerOutcome>> {
        ready(Ok(Quote { price: ask.id * 10 }))
    }
}
// --8<-- [end:responder]

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        // The broker's request policy: its live publisher asks.
        b.include(subscriber("orders", Price).build())
            .out(Pricing, Request)
            // The reply goes to the address the question names.
            .include(
                subscriber("quotes.ask", QuotePrice)
                    .reply()
                    .to("quotes.unrouted")
                    .build(),
            )
            .out_reply(Publish)
            .transform(ToRequester)
    })
}
// --8<-- [end:app]

/// The app with every handler of this file.
fn full_app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber("orders.slow", PriceLater).build())
            .out(Pricing, Request)
            .include(subscriber("orders.stock", Reserve).build())
            .out(Pricing, Request)
            .include(
                subscriber("quotes.ask", QuotePrice)
                    .reply()
                    .to("quotes.unrouted")
                    .build(),
            )
            .out_reply(Publish)
            .transform(ToRequester)
            .include(
                subscriber("stock.ask", CheckStock)
                    .reply()
                    .to("stock.unrouted")
                    .build(),
            )
            .out_reply(Publish)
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

    use super::{Order, Priced, Waiting, app, full_app};

    #[tokio::test]
    async fn an_order_is_priced_by_the_quote_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 4 })
            .to("orders")
            .publish()
            .await?;

        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        broker
            .subscriber("quotes.ask")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        Ok(())
    }

    #[tokio::test]
    async fn the_handler_works_on_while_the_question_is_out() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(full_app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 4 })
            .to("orders.slow")
            .publish()
            .await?;

        broker
            .published::<Waiting>("orders.waiting")
            .assert_called_once()
            .with(&Waiting { id: 4 });
        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        Ok(())
    }

    #[tokio::test]
    async fn an_order_nothing_is_left_for_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(full_app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&Order { id: 4 })
            .to("orders.stock")
            .publish()
            .await?;

        broker
            .subscriber("orders.stock")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }
}
