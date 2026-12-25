//! What the test harness mounts on the app's brokers from outside the app: the subscriptions a
//! test adds to respond in place of other services.

use std::{fmt, mem, sync::Arc};

use crate::bindable::ConnectedSlot;
use crate::sink::CoreSink;
use crate::{
    BrokerLifecycle, HandlerMetadata, Identity, PublishIdentity, RouterDef, SendBroker, Tasks,
};

use super::service::{RegisteredBroker, scope_delivery};
use super::{Mounted, RustStream};

/// The app's brokers, taken for the time the test mounts its stand-ins on them, and what those
/// mounts made.
#[doc(hidden)]
pub struct StandInParts<State> {
    brokers: Vec<RegisteredBroker>,
    continuations: Tasks,
    starters: Vec<Mounted<State>>,
    handlers: Vec<HandlerMetadata>,
}

impl<State> fmt::Debug for StandInParts<State> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StandInParts")
            .field("brokers", &self.brokers.len())
            .field("stand_ins", &self.handlers.len())
            .finish_non_exhaustive()
    }
}

impl<State: Send + Sync + 'static> StandInParts<State> {
    /// The app's brokers in the order they are registered, each with its label.
    #[doc(hidden)]
    pub fn brokers(&self) -> impl Iterator<Item = (Option<&str>, &dyn BrokerLifecycle)> {
        self.brokers
            .iter()
            .map(|broker| (broker.label.as_deref(), &*broker.lifecycle))
    }

    /// Mounts `routes` on the app's broker at `index` of [`brokers`](Self::brokers), without the
    /// app's layers and publish pipeline.
    ///
    /// # Panics
    ///
    /// Panics if the broker at `index` is not a `B`.
    #[doc(hidden)]
    pub fn mount_stand_in<B, Routes>(&mut self, index: usize, routes: Routes)
    where
        B: SendBroker + 'static,
        Routes: RouterDef<B, State>,
    {
        let slot = self.brokers[index]
            .lifecycle
            .connected_slot()
            .downcast_ref::<ConnectedSlot<B>>()
            .expect("a broker of type B holds the slot of type B");
        let mut sink = CoreSink::<B, State>::new();
        routes.mount(&Identity, &PublishIdentity, &PublishIdentity, &mut sink);
        let (bound, handlers) = sink.into_parts();
        for ((bound, workers), meta) in bound.into_iter().zip(handlers) {
            let slot = Arc::clone(slot);
            let tasks = self.continuations.clone();
            self.starters.push(Mounted {
                workers,
                start: Box::new(move |state, launch| {
                    let scope_delivery = Arc::new(scope_delivery(&launch, index));
                    let connected = slot
                        .lock()
                        .expect("connected slot mutex poisoned")
                        .clone()
                        .expect("brokers connect before subscriptions open");
                    bound(connected, state, scope_delivery, tasks, launch)
                }),
            });
            self.handlers.push(meta);
        }
    }
}

impl<Layers, State, Pipeline, Phase> RustStream<Layers, State, Pipeline, Phase> {
    pub(super) fn stand_in_parts(&mut self) -> StandInParts<State> {
        StandInParts {
            brokers: mem::take(&mut self.brokers),
            continuations: self.continuations.clone(),
            starters: Vec::new(),
            handlers: Vec::new(),
        }
    }

    pub(super) fn put_stand_ins(&mut self, mut parts: StandInParts<State>) {
        self.brokers = parts.brokers;
        // In front of the app's own, so a stand-in is open before the app sends anything. The two
        // lists are zipped by position, so they move together.
        parts.starters.append(&mut self.starters);
        self.stand_ins += parts.handlers.len();
        parts.handlers.append(&mut self.handlers);
        self.starters = parts.starters;
        self.handlers = parts.handlers;
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::ready;
    use std::num::NonZeroUsize;

    use ruststream_memory::{MemoryBroker, MemorySource};
    use ruststream_runtime::{
        AppInfo, Context, Described, Deserialized, Handle, HandlerOutcome, Input, Router,
        SoloDeserialized, Workers, subscriber,
    };

    use crate::RustStream;

    /// The delivery's bytes, decoded by no codec.
    struct Raw<'a>(#[allow(dead_code)] &'a [u8]);

    impl Deserialized for Raw<'_> {
        type Output<'a> = Raw<'a>;
        type Error = Infallible;

        fn from_payload(payload: &[u8]) -> Result<Raw<'_>, Infallible> {
            Ok(Raw(payload))
        }
    }

    impl Input for Raw<'_> {
        type Axis = SoloDeserialized<Raw<'static>>;
    }

    struct Accept;

    impl Handle<Raw<'_>> for Accept {
        fn handle(
            &self,
            _raw: &Raw<'_>,
            _outs: &(),
            _ctx: &mut Context<'_>,
        ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
            ready(Ok(()))
        }
    }

    #[test]
    fn a_stand_in_is_placed_and_not_described() {
        let two = NonZeroUsize::new(2).expect("two is not zero");
        let mut app = RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
            MemoryBroker::new(),
            |b| {
                b.include(subscriber(MemorySource::new("orders"), Accept).build())
                    .workers(Workers::threads(two))
            },
        );

        let mut parts = app.stand_in_parts();
        parts.mount_stand_in::<MemoryBroker, _>(
            0,
            Router::<MemoryBroker>::new()
                .include(subscriber(MemorySource::new("quotes"), Accept).build()),
        );
        app.put_stand_ins(parts);

        let names: Vec<&str> = app.handlers().iter().map(|meta| &*meta.name).collect();
        assert_eq!(names, ["orders"]);
        let described: Vec<&str> = app
            .described_handlers()
            .iter()
            .map(|meta| &*meta.name)
            .collect();
        assert_eq!(described, ["orders"]);

        // The stand-in is mounted first, on core 0; the app's two threads follow it.
        let layout = app.layout(3).expect("two dedicated cores fit three");
        assert_eq!(layout.cores(0), [0]);
        assert_eq!(layout.cores(1), [1, 2]);
    }
}
