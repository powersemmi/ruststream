//! The subscription that addresses nothing and the naming transform the `retry` suites share.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::copied_queue::ShapedSubscriber;

use ruststream::runtime::{ForReply, Names, Outgoing, PublishContext, PublishTransform};
use ruststream::{NamedCopies, Subscribe, Subscriber, SubscriptionSource};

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
