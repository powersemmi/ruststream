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
message!(StockRequest { id: u64 }, FixedName, "stock.request");
message!(NothingLeft { back_in_days: u32 }, CallerName, "");

// --8<-- [start:request]
#[derive(Debug, PartialEq, Deserialize, Serialize, schemars::JsonSchema)]
struct QuoteRequest {
    id: u64,
}

impl OutgoingDestination for QuoteRequest {
    type Form = FixedName;

    const DESTINATION: &'static str = "quotes.request";
}

impl MessageHeaders for QuoteRequest {
    type Contract = NoHeaders;
}

/// The request names the type of its response.
impl MessageResponse for QuoteRequest {
    type Response = Quote;
}
// --8<-- [end:request]

struct Pricing;

impl OutSlot for Pricing {
    const NAME: &'static str = "Pricing";
    type Destination = Reads;
}

impl PublishedThrough<Pricing> for QuoteRequest {}
impl PublishedThrough<Pricing> for Waiting {}
impl PublishedThrough<Pricing> for Priced {}
impl PublishedThrough<Pricing> for StockRequest {}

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
            .message(&QuoteRequest { id: order.id })
            .request()
            .response()
            .await
            .map_err(|err| match err {
                // The response is not a quote, and the next one would not be either.
                RequestError::Decode(_) => HandlerOutcome::drop(),
                // No response came: the next attempt may get one.
                _ => HandlerOutcome::retry(),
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
        // The request is sent here, and waits two seconds for its response.
        let sent = pricing
            .message(&QuoteRequest { id: order.id })
            .timeout(Duration::from_secs(2))
            .request()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
        // The handler goes on while the response is on its way.
        pricing
            .message(&Waiting { id: order.id })
            .publish()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
        // A response that came in the meantime waits in the sent request.
        let quote = sent.response().await.map_err(|_| HandlerOutcome::retry())?;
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

/// One of two responses: the first variant that decodes.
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

impl MessageResponse for StockRequest {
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
        let request = StockRequest { id: order.id };
        let sending = outs.get(Pricing).message(&request).request();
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
// --8<-- [end:enum]

struct CheckStock;

impl Handle<StockRequest, NothingLeft> for CheckStock {
    fn handle(
        &self,
        request: &StockRequest,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<NothingLeft, HandlerOutcome>> {
        tracing::info!(request.id, "nothing left");
        ready(Ok(NothingLeft { back_in_days: 3 }))
    }
}

// --8<-- [start:responder]
/// Returns the response and nothing else.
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
// --8<-- [end:responder]

// --8<-- [start:app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        // The broker's request policy: its live publisher sends requests.
        b.include_router(other_requests())
            .include(subscriber("orders", Price).build())
            .out(Pricing, Request)
            // Each reply goes to the address its request names.
            .include(
                subscriber("quotes.request", QuotePrice)
                    .reply()
                    .to("quotes.unrouted")
                    .build(),
            )
            .out_reply(Publish)
            .transform(ToRequester)
    })
}
// --8<-- [end:app]

/// The other requesters of this file, and the stock service that responds to one of them.
fn other_requests() -> impl RouterDef<MemoryBroker> {
    Router::new()
        .include(subscriber("orders.slow", PriceLater).build())
        .out(Pricing, Request)
        .include(subscriber("orders.stock", Reserve).build())
        .out(Pricing, Request)
        .include(
            subscriber("stock.request", CheckStock)
                .reply()
                .to("stock.unrouted")
                .build(),
        )
        .out_reply(Publish)
        .transform(ToRequester)
        .build()
}

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::{error::Error, future::ready, sync::Arc};

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;
    use ruststream::{ConnectedBroker, nonzero};
    use tokio::sync::Notify;

    use super::{Order, Price, Priced, Pricing, QuoteRequest, Waiting, app};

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
            .subscriber("quotes.request")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        Ok(())
    }

    #[tokio::test]
    async fn the_handler_works_on_while_the_request_is_out() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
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
        let tb = TestApp::start(app()).await?;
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

    /// A quote service that takes a request and never responds.
    struct SilentQuotes {
        asked: Arc<Notify>,
    }

    impl Handle<QuoteRequest> for SilentQuotes {
        fn handle(
            &self,
            _request: &QuoteRequest,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<(), HandlerOutcome>> {
            self.asked.notify_one();
            ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn an_order_is_retried_when_the_broker_fails_before_the_quote()
    -> Result<(), Box<dyn Error>> {
        let asked = Arc::new(Notify::new());
        let silent_quotes = SilentQuotes {
            asked: Arc::clone(&asked),
        };
        let bus = MemoryBroker::new();
        let app = RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(bus.clone(), |b| {
            b.include(subscriber("orders", Price).build())
                // The shut-down bus redelivers the retry at once: one attempt ends the test.
                .max_attempts(nonzero!(1u32))
                .out(Pricing, Request)
                .include(subscriber("quotes.request", silent_quotes).build())
        });
        let tb = TestApp::start(app).await?;
        let broker = tb.broker::<MemoryBroker>();
        let order = Order { id: 4 };
        // The broker goes away while the handler waits for the quote.
        let (published, closed) =
            tokio::join!(broker.message(&order).to("orders").publish(), async {
                asked.notified().await;
                bus.connect().await?.shutdown().await
            });
        published?;
        closed?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::retry());
        Ok(())
    }
}
