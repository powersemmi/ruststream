//! A subscription of the in-memory broker whose retry copies go to a subject of their own, so a
//! test reads them without the subscription consuming them again.

// The subscriber it wraps carries no Send bound, as in the suites that mount it.
#![allow(clippy::future_not_send)]

use std::future::ready;

use ruststream::{
    AddressedCopies, RedeliveryAddress, RedeliveryAddressed, Subscribe, Subscriber,
    SubscriptionSource,
};

use crate::copied_queue::ShapedSubscriber;

/// Subscribes `retried` with the native delayed redelivery taken away, so a `retry_after` takes
/// the runtime's own copy path; the copy goes to `copies`.
#[derive(Debug, Clone)]
pub(crate) struct CopiedSubscription;

impl CopiedSubscription {
    pub(crate) const fn new() -> Self {
        Self
    }
}

impl<C: Subscribe> SubscriptionSource<C> for CopiedSubscription
where
    C::Subscriber: Subscriber,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = AddressedCopies;

    // The returned lifetime is fixed by the trait, so it cannot be narrowed to `&'static str`.
    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "retried"
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe("retried").await?))
    }
}

impl<C: Subscribe> RedeliveryAddressed<C> for CopiedSubscription
where
    C::Subscriber: Subscriber,
{
    fn redelivery_address(
        &self,
        _connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        ready(Ok(RedeliveryAddress::new("copies")))
    }
}
