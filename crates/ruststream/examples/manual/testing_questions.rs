//! The service of `examples/testing_questions.rs` written without the `macros` feature, under the
//! same tests.
//!
//! ```text
//! cargo test --example manual_testing_questions --no-default-features --features testing,memory,json,tokio
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::future::ready;

use ruststream::memory::prelude::*;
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

message!(Order { id: u64 }, FixedName, "orders");
message!(Ask { id: u64 }, FixedName, "quotes.ask");
message!(Quote { price: u64 }, CallerName, "");
message!(
    Priced {
        id: u64,
        price: u64
    },
    FixedName,
    "orders.priced"
);

impl MessageResponse for Ask {
    type Response = Quote;
}

struct Pricing;

impl OutSlot for Pricing {
    const NAME: &'static str = "Pricing";
    type Destination = Reads;
}

impl PublishedThrough<Pricing> for Ask {}
impl PublishedThrough<Pricing> for Priced {}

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
        let ask = Ask { id: order.id };
        let quote = pricing
            .message(&ask)
            .request()
            .response()
            .await
            .map_err(|_| HandlerOutcome::drop())?;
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

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber("orders", Price).build())
            .out(Pricing, Request)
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

/// The asking service alone: the one that answers is another service, and it is down.
fn alone() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber("orders", Price).build())
            .out(Pricing, Request)
    })
}

// The scenarios are the tests below; the command in the header runs them.
fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Ask, Order, Priced, Pricing, Quote, alone, app};

    // --8<-- [start:both_sides]
    #[tokio::test]
    async fn an_order_is_priced_with_the_quote() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker.message(&Order { id: 4 }).publish().await?;

        // The question, with the handler that answers it.
        broker
            .subscriber("quotes.ask")
            .assert_called_once()
            .with(&Ask { id: 4 })
            .settled(HandlerOutcome::ack());
        // What the asking handler made of the answer. Its slot shows the question as well.
        broker
            .published::<Priced>("orders.priced")
            .assert_called_once()
            .with(&Priced { id: 4, price: 40 });
        tb.out::<Pricing>().assert_called(2);
        Ok(())
    }
    // --8<-- [end:both_sides]

    // --8<-- [start:answer]
    #[tokio::test]
    async fn a_quote_is_ten_times_the_id() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        // Published, the question names no address, so the answer goes to the name of the mount
        // site.
        broker.message(&Ask { id: 7 }).publish().await?;

        broker
            .published::<Quote>("quotes.unrouted")
            .assert_called_once()
            .with(&Quote { price: 70 });
        Ok(())
    }
    // --8<-- [end:answer]

    // --8<-- [start:nobody]
    #[tokio::test(start_paused = true)]
    async fn an_order_nobody_prices_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(alone()).await?;
        let broker = tb.broker::<MemoryBroker>();
        // The handler waits ten seconds for its answer. On a paused clock they pass as soon as
        // nothing of the app can run, so the publish returns at once.
        broker.message(&Order { id: 4 }).publish().await?;

        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        Ok(())
    }
    // --8<-- [end:nobody]
}
