//! What the test harness mounts on the app's brokers from outside the app: the subscriptions a
//! test adds to respond in place of other services.

use std::sync::Arc;

use super::{Starter, service::TestParts};
use crate::bindable::ConnectedSlot;
use crate::sink::RouterSink;
use crate::{BrokerLifecycle, Identity, PublishIdentity, RouterDef, ScopeDelivery, SendBroker};

impl<State: Send + Sync + 'static> TestParts<State> {
    /// The app's brokers in the order they are registered, each with its label.
    #[doc(hidden)]
    pub fn brokers(&self) -> impl Iterator<Item = (Option<&str>, &dyn BrokerLifecycle)> {
        self.brokers
            .iter()
            .map(|broker| (broker.label.as_deref(), &*broker.lifecycle))
    }

    /// Mounts `routes` on the app's broker at `index` of [`brokers`](Self::brokers) and appends a
    /// starter per subscription to `starters`, for the harness to run ahead of the app's own.
    ///
    /// The app's layers and publish pipeline do not wrap these routes, and its handler metadata
    /// does not list them.
    ///
    /// # Panics
    ///
    /// Panics if the broker at `index` is not a `B`.
    #[doc(hidden)]
    pub fn mount_stand_in<B, Routes>(
        &mut self,
        index: usize,
        routes: Routes,
        starters: &mut Vec<Starter<State>>,
    ) where
        B: SendBroker + 'static,
        Routes: RouterDef<B, State>,
    {
        let slot = self.brokers[index]
            .lifecycle
            .connected_slot()
            .downcast_ref::<ConnectedSlot<B>>()
            .expect("a broker of type B holds the slot of type B");
        let mut sink = RouterSink::<B, State>::new();
        routes.mount(&Identity, &PublishIdentity, &PublishIdentity, &mut sink);
        let (bound, handlers) = sink.into_parts();
        for (bound, meta) in bound.into_iter().zip(handlers) {
            let slot = Arc::clone(slot);
            let subscription = self.test_hooks.subscribed(index, &meta.name);
            let tasks = self.continuations.clone();
            let scope_delivery = Arc::new(ScopeDelivery::new().with_harness(
                self.test_hooks.clone(),
                index,
                subscription,
            ));
            starters.push(Box::new(move |state, shutdown| {
                let connected = slot
                    .lock()
                    .expect("connected slot mutex poisoned")
                    .clone()
                    .expect("brokers connect before subscriptions open");
                bound(connected, state, scope_delivery, tasks, shutdown)
            }));
        }
    }
}
