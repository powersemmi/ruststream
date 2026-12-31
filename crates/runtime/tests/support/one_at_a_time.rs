//! A source that hands its subscription out as single deliveries only, so `Buffered` can wrap a
//! broker whose own subscriber delivers batches.

// The subscriber it wraps carries no Send bound, as in the suites that mount it.
#![allow(clippy::future_not_send)]

use futures::Stream;
use ruststream::{
    ConnectedBroker, CountsDeliveries, DeclareRetryError, RedeliveryAddress, RedeliveryAddressed,
    RetryDeclaration, Seekable, Subscriber, SubscriptionSource,
};

/// `Source`, opening its subscriber without the batches it has of its own.
#[derive(Debug, Clone)]
pub(crate) struct OneAtATime<Source>(pub(crate) Source);

impl<C, Source> SubscriptionSource<C> for OneAtATime<Source>
where
    C: ConnectedBroker,
    Source: SubscriptionSource<C> + Send + Sync,
    Source::Subscriber: Send,
{
    type Subscriber = OneAtATimeSubscriber<Source::Subscriber>;
    type Copies = Source::Copies;

    fn name(&self) -> &str {
        self.0.name()
    }

    fn declare_retry(self, declaration: &RetryDeclaration) -> Self {
        Self(self.0.declare_retry(declaration))
    }

    fn declare_retry_on(
        &self,
        connected: &C,
        declaration: &RetryDeclaration,
    ) -> Result<(), DeclareRetryError> {
        self.0.declare_retry_on(connected, declaration)
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(OneAtATimeSubscriber(self.0.subscribe(connected).await?))
    }
}

impl<C, Source> CountsDeliveries<C> for OneAtATime<Source>
where
    Self: SubscriptionSource<C, Copies = Source::Copies>,
    C: ConnectedBroker,
    Source: CountsDeliveries<C>,
{
    fn uncounted(&self) -> Option<&'static str> {
        self.0.uncounted()
    }
}

impl<C, Source> RedeliveryAddressed<C> for OneAtATime<Source>
where
    Self: SubscriptionSource<C, Copies = Source::Copies>,
    C: ConnectedBroker,
    Source: RedeliveryAddressed<C>,
{
    fn redelivery_address(
        &self,
        connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        self.0.redelivery_address(connected)
    }
}

/// The subscriber [`OneAtATime`] opens: it streams what the wrapped one streams.
pub(crate) struct OneAtATimeSubscriber<S>(S);

impl<S: Subscriber> Subscriber for OneAtATimeSubscriber<S> {
    type Message = S::Message;
    type Error = S::Error;

    const READS_HEADERS: bool = S::READS_HEADERS;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        self.0.stream()
    }
}

impl<S: Seekable> Seekable for OneAtATimeSubscriber<S> {
    type Seeker = S::Seeker;

    fn seeker(&self) -> S::Seeker {
        self.0.seeker()
    }
}
