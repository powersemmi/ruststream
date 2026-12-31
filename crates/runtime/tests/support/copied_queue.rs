//! A subscription whose retry copies this process publishes: the in-memory broker with its native
//! delayed redelivery taken away, which is what most real transports look like.

// The subscriber it wraps carries no Send bound, as in the suites that mount it.
#![allow(clippy::future_not_send)]

use std::future::ready;

use futures::{Stream, StreamExt};
use ruststream::{
    AckError, AddressedCopies, HeaderMap, IncomingMessage, RedeliveryAddress, RedeliveryAddressed,
    Settle, Subscribe, Subscriber, SubscriptionSource,
};

/// The header a delivery reports its broker-side delivery count from, so a test can hand a
/// delivery the count a real transport would have given it.
const DELIVERY_COUNT: &str = "x-delivery-count";

/// A subscription of a broker that holds no delivery back for a delay: the runtime publishes the
/// copies, to the subscription's own name.
#[derive(Debug, Clone)]
pub(crate) struct Queue {
    pub(crate) name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for Queue
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

impl<C: Subscribe> RedeliveryAddressed<C> for Queue
where
    C::Subscriber: Subscriber,
{
    fn redelivery_address(
        &self,
        _connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

pub(crate) struct ShapedSubscriber<S>(pub(crate) S);

impl<S: Subscriber> Subscriber for ShapedSubscriber<S> {
    type Message = ShapedMessage<S::Message>;
    type Error = S::Error;

    const READS_HEADERS: bool = S::READS_HEADERS;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        self.0.stream().map(|item| item.map(ShapedMessage))
    }
}

/// A delivery that settles like the broker's own, keeps the default, unsupported delayed redelivery,
/// and reports the delivery count planted in its headers, or none.
pub(crate) struct ShapedMessage<M>(M);

impl<M: IncomingMessage> IncomingMessage for ShapedMessage<M> {
    fn payload(&self) -> &[u8] {
        self.0.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.0.headers()
    }

    fn redelivery_count(&self) -> Option<u64> {
        self.0
            .headers()
            .get_str(DELIVERY_COUNT)
            .and_then(|value| value.parse().ok())
    }
}

impl<M: Settle> Settle for ShapedMessage<M> {
    async fn ack(self) -> Result<(), AckError> {
        self.0.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        self.0.nack(requeue).await
    }
}
