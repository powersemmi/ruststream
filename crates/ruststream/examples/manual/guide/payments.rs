//! The payments side of the shop without the `macros` feature: the messages declare their
//! destination through the trait impls the derive would write, and the subscriber is a named type
//! with an `impl Handle`.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use ruststream::codec::CborCodec;
use ruststream::memory::prelude::*;
use ruststream::schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::orders::Line;
use crate::state::Shop;

// --8<-- [start:codec]
/// The codec of the topics between the shop's own steps: CBOR is smaller than JSON, and no
/// other team reads them.
pub(crate) const INTERNAL: CborCodec = CborCodec;
// --8<-- [end:codec]

// --8<-- [start:request]
/// What the orders side asks payments to charge.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
pub(crate) struct PaymentRequest {
    pub(crate) order: u64,
    pub(crate) customer: String,
    pub(crate) lines: Vec<Line>,
    pub(crate) amount_cents: u64,
    pub(crate) request_id: String,
}

// What `#[derive(Outgoing)]` with `#[outgoing(name = "payments.requested")]` writes.
impl OutgoingDestination for PaymentRequest {
    type Form = FixedName;

    const DESTINATION: &'static str = "payments.requested";
}

impl MessageHeaders for PaymentRequest {
    type Contract = NoHeaders;
}

impl MessageInfo for PaymentRequest {
    const NAME: &'static str = "PaymentRequest";
    const DESCRIPTION: Option<&'static str> = Some("What the orders side asks payments to charge.");
}

/// A charged order, on its way to shipping.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
pub(crate) struct Paid {
    pub(crate) order: u64,
    pub(crate) customer: String,
    pub(crate) lines: Vec<Line>,
}

impl OutgoingDestination for Paid {
    type Form = FixedName;

    const DESTINATION: &'static str = "payments.settled";
}

impl MessageHeaders for Paid {
    type Contract = NoHeaders;
}

impl MessageInfo for Paid {
    const NAME: &'static str = "Paid";
    const DESCRIPTION: Option<&'static str> = Some("A charged order, on its way to shipping.");
}
// --8<-- [end:request]

/// Why the payment provider refused a charge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The card does not cover the amount; another try gets the same answer.
    Declined,
    /// The provider's rate limit is used up for the current second.
    Busy,
    /// The provider did not answer.
    // The stand-in below always answers; a real client returns this for a call that failed.
    #[allow(dead_code)]
    Unavailable,
}

// --8<-- [start:provider]
/// The payment provider, as far as the shop needs it.
pub(crate) trait PaymentProvider: Send + Sync + 'static {
    /// Charges `request`, or says why not.
    fn charge(&self, request: &PaymentRequest) -> impl Future<Output = Result<(), Refusal>> + Send;
}
// --8<-- [end:provider]

/// The card limit the payment provider enforces, in cents.
const CARD_LIMIT_CENTS: u64 = 100_000;
/// How many charges a second the payment provider accepts.
const CHARGES_PER_SECOND: u32 = 50;

/// Stands in for the payment provider's client: it declines amounts over the card limit and
/// answers `Busy` past its rate limit.
#[derive(Debug)]
pub(crate) struct Gateway {
    limit_cents: u64,
    per_second: u32,
    window: Mutex<(Instant, u32)>,
}

impl Gateway {
    pub(crate) fn new(limit_cents: u64, per_second: u32) -> Self {
        Self {
            limit_cents,
            per_second,
            window: Mutex::new((Instant::now(), 0)),
        }
    }

    /// The client the shop runs with.
    pub(crate) fn production() -> Self {
        Self::new(CARD_LIMIT_CENTS, CHARGES_PER_SECOND)
    }
}

impl PaymentProvider for Gateway {
    async fn charge(&self, request: &PaymentRequest) -> Result<(), Refusal> {
        if request.amount_cents > self.limit_cents {
            return Err(Refusal::Declined);
        }
        let admitted = {
            let mut window = self.window.lock().await;
            if window.0.elapsed() >= Duration::from_secs(1) {
                *window = (Instant::now(), 0);
            }
            let admitted = window.1 < self.per_second;
            window.1 += u32::from(admitted);
            admitted
        };
        if admitted { Ok(()) } else { Err(Refusal::Busy) }
    }
}

// --8<-- [start:charge]
/// How long a busy provider asks its callers to wait.
pub(crate) const BACKOFF: Duration = Duration::from_secs(1);

/// Charges an order through the payment provider.
struct Charge<G>(PhantomData<G>);

// The state type is the last parameter of `Handle`; the mount checks it against the app's.
impl<G: PaymentProvider> Handle<PaymentRequest, Paid, (), (), Shop<G>> for Charge<G> {
    async fn handle(
        &self,
        request: &PaymentRequest,
        _outs: &(),
        ctx: &mut Context<'_, (), Shop<G>>,
    ) -> Result<Paid, HandlerOutcome> {
        let State(gateway) = State::<Arc<G>>::from_context(ctx).await?;
        match gateway.charge(request).await {
            Ok(()) => Ok(Paid {
                order: request.order,
                customer: request.customer.clone(),
                lines: request.lines.clone(),
            }),
            // Past the rate limit: a redelivery right now would be refused again.
            Err(Refusal::Busy) => Err(HandlerOutcome::retry_after(BACKOFF)),
            // No answer: try again at once, up to the attempt cap.
            Err(Refusal::Unavailable) => Err(HandlerOutcome::retry()),
            // A refused card stays refused.
            Err(Refusal::Declined) => {
                tracing::warn!(order = request.order, "card declined, payment dropped");
                Err(HandlerOutcome::drop())
            }
        }
    }
}
// --8<-- [end:charge]

// --8<-- [start:routes]
/// The payments side's subscriber: five deliveries at most, then the dead-letter topic.
pub(crate) fn routes<G: PaymentProvider>() -> impl RouterDef<MemoryBroker, Shop<G>> {
    Router::new()
        .with_codec(INTERNAL)
        .include(
            subscriber(PaymentRequest::DESTINATION, Charge::<G>(PhantomData))
                .describe("Charges an order through the payment provider.")
                .reply()
                .build(),
        )
        .max_attempts(nonzero!(5u32))
        .dead_letter("payments.dead")
        .out_reply(Publish)
        .codec(INTERNAL)
        .build()
}
// --8<-- [end:routes]

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::future::ready;

    use ruststream::codec::CborCodec;
    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{BACKOFF, Gateway, Paid, PaymentProvider, PaymentRequest, Refusal};
    use crate::orders::Line;
    use crate::service::{shop, test_broker};

    fn request(order: u64, amount_cents: u64) -> PaymentRequest {
        PaymentRequest {
            order,
            customer: "ada@example.com".to_owned(),
            lines: vec![Line {
                sku: "mug".to_owned(),
                quantity: 1,
                price_cents: amount_cents,
            }],
            amount_cents,
            request_id: format!("req-{order}"),
        }
    }

    // --8<-- [start:busy]
    #[tokio::test(start_paused = true)]
    async fn a_busy_provider_is_asked_again_after_the_backoff() -> Result<(), Box<dyn Error>> {
        // A provider that takes one charge a second.
        let gateway = Gateway::new(100_000, 1);
        let tb = TestApp::start(shop(test_broker(), gateway)).await?;
        let broker = tb.broker::<MemoryBroker>();
        for order in [1, 2] {
            broker
                .message(&request(order, 500))
                .with_codec(CborCodec)
                .publish()
                .await?;
        }
        broker
            .subscriber("payments.requested")
            .assert_called(2)
            .settled(HandlerOutcome::retry_after(BACKOFF));

        tb.advance(BACKOFF).await?;
        broker
            .subscriber("payments.requested")
            .assert_called(3)
            .settled(HandlerOutcome::ack());
        broker
            .published::<Paid>("payments.settled")
            .assert_called(2);
        Ok(())
    }
    // --8<-- [end:busy]

    // --8<-- [start:dead_letter]
    /// A provider that does not answer.
    struct Offline;

    impl PaymentProvider for Offline {
        fn charge(
            &self,
            _request: &PaymentRequest,
        ) -> impl Future<Output = Result<(), Refusal>> + Send {
            ready(Err(Refusal::Unavailable))
        }
    }

    #[tokio::test]
    async fn a_silent_provider_sends_the_request_to_the_dead_letter_topic()
    -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(shop(test_broker(), Offline)).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&request(3, 500))
            .with_codec(CborCodec)
            .publish()
            .await?;

        broker.subscriber("payments.requested").assert_called(5);
        broker
            .published::<PaymentRequest>("payments.dead")
            .assert_called_once()
            .with_codec(&CborCodec, &request(3, 500));
        Ok(())
    }
    // --8<-- [end:dead_letter]

    #[tokio::test]
    async fn a_declined_card_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(shop(test_broker(), Gateway::production())).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker
            .message(&request(4, 1_000_000))
            .with_codec(CborCodec)
            .publish()
            .await?;

        broker
            .subscriber("payments.requested")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        broker
            .published::<Paid>("payments.settled")
            .assert_not_called();
        Ok(())
    }
}
