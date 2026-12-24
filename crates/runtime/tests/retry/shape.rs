//! The subscriptions and the naming transform the `retry` suites share.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use futures::{Stream, StreamExt};
use ruststream::runtime::{ForReply, Names, Outgoing, PublishContext, PublishTransform};
use ruststream::{
    AckError, HeaderMap, IncomingMessage, NamedCopies, Settle, Subscribe, Subscriber,
    SubscriptionSource,
};

/// The broker's subscriber, with its deliveries reshaped to report what most transports report.
pub(super) struct ShapedSubscriber<S>(pub(super) S);

impl<S: Subscriber> Subscriber for ShapedSubscriber<S> {
    type Message = ShapedMessage<S::Message>;
    type Error = S::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        self.0.stream().map(|item| item.map(ShapedMessage))
    }
}

/// A delivery that settles like the broker's own and keeps the trait defaults for its delivery
/// count and its delayed redelivery, which is what nearly every real broker ships.
pub(super) struct ShapedMessage<M>(M);

impl<M: IncomingMessage> IncomingMessage for ShapedMessage<M> {
    fn payload(&self) -> &[u8] {
        self.0.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.0.headers()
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

/// A subscription that reads many destinations and addresses none of them: a filter, a wildcard,
/// a pattern. The mount site is what names where a copy goes.
#[derive(Debug, Clone)]
pub(super) struct Filter {
    pub(super) name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for Filter
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = NamedCopies;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

/// Names the destination per delivery, from a header the delivery carries: what a wildcard
/// subscription needs, and what only a transform reading the delivery can do. It stamps the topic it
/// read on the copy as well.
#[derive(Debug, Clone, Copy)]
pub(super) struct ToOriginalTopic;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ToOriginalTopic {
    type Destination = Names;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        let topic = cx
            .headers()
            .get_str("x-topic")
            .unwrap_or_else(|| cx.name())
            .to_owned();
        out.headers_mut().insert("x-named-for", topic.clone());
        out.set_name(topic);
    }
}
