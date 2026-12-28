//! What one subscription dispatches under, and the slot one delivery waits in on its way to
//! the settle.

#[cfg(any(ruststream_alloc, feature = "testing"))]
use alloc::sync::Arc;
use core::fmt;
use core::marker::PhantomData;
#[cfg(feature = "otel")]
use std::sync::OnceLock;

#[cfg(feature = "otel")]
use opentelemetry::KeyValue;

#[cfg(doc)]
use crate::context::Context;
use crate::host::{HostDetach, PrepareKept};
#[cfg(feature = "tokio")]
use crate::main_runtime::MainRuntime;
#[cfg(feature = "poll-diagnostics")]
use crate::poll_diagnostics::PollDiagnostics;
#[cfg(feature = "poll-diagnostics")]
use crate::poll_diagnostics::PollSampler;
use crate::redelivery::{RetryCopies, ScopeDelivery};
#[cfg(feature = "testing")]
use crate::testing::coordinator::TestHooks;
use crate::{IncomingMessage, RetryDeclaration};

/// Per-subscription publish context threaded into every delivery's [`Context`]: the
/// broker-agnostic `retry_after` fallback of this registration and what the mount site declared
/// about it. What a delivery leaves behind goes to the runner's
/// [`Detach`](crate::host::Detach), which the loop carries beside it.
#[doc(hidden)]
pub struct Delivery<C = ()> {
    /// What the mount site declared with `max_attempts(..)` and `dead_letter(..)`. Read only
    /// where the runtime is the one moving the delivery.
    pub(crate) declaration: RetryDeclaration,
    /// Which count that cap reads, settled where the subscription opens.
    pub(crate) attempts: AttemptCount,
    /// The runtime the app runs on, captured where the subscription opens, inside the app's
    /// startup: a handler reaches it through
    /// [`Context::main_runtime`](crate::context::Context::main_runtime) to send work there.
    /// `None` for a subscription a runner opened outside any Tokio runtime.
    #[cfg(feature = "tokio")]
    pub(crate) runtime: Option<MainRuntime>,
    /// The harness's recording-and-quiescence hooks for this scope. Empty (uninstalled) outside a
    /// [`TestApp`](https://docs.rs/ruststream/latest/ruststream/testing/struct.TestApp.html) run, so the per-delivery read is a single atomic load.
    #[cfg(feature = "testing")]
    pub(crate) hooks: Arc<TestHooks>,
    /// This broker's registration index, used to scope recorded deliveries per broker.
    #[cfg(feature = "testing")]
    pub(crate) scope_id: usize,
    /// The subscription of the app this delivery comes through, identifying its records.
    #[cfg(feature = "testing")]
    pub(crate) subscription: usize,
    /// Times every Nth poll of this subscription's handler.
    #[cfg(feature = "poll-diagnostics")]
    pub(crate) poll: PollSampler,
    /// The subscription's `messaging.destination.name` attribute, built at its first batch: the
    /// batch-size histogram records every batch under it, and building it per batch would copy
    /// the name each time. A subscription that never batches never builds it.
    #[cfg(feature = "otel")]
    destination: OnceLock<KeyValue>,
    /// The broker's per-delivery context this subscription's transforms read: it types the
    /// context, and a delivery context is only ever lent with its own.
    _context: PhantomData<fn() -> C>,
}

impl<C> Delivery<C> {
    /// The context one subscription dispatches under: its own retry path over what the whole
    /// scope shares.
    #[cfg_attr(not(feature = "poll-diagnostics"), allow(unused_variables))]
    pub(crate) fn for_subscription(
        scope: &ScopeDelivery,
        subscription: &str,
        declaration: RetryDeclaration,
    ) -> Self {
        Self {
            declaration,
            attempts: AttemptCount::Reported,
            #[cfg(feature = "tokio")]
            runtime: MainRuntime::try_current(),
            #[cfg(feature = "testing")]
            hooks: Arc::clone(scope.hooks()),
            #[cfg(feature = "testing")]
            scope_id: scope.scope_id(),
            #[cfg(feature = "testing")]
            subscription: scope.subscription(),
            #[cfg(feature = "poll-diagnostics")]
            poll: scope.poll().register(subscription),
            #[cfg(feature = "otel")]
            destination: OnceLock::new(),
            _context: PhantomData,
        }
    }

    /// A delivery context outside any scope, with no retry path: what a runner's own tests drive
    /// the dispatch functions under.
    #[doc(hidden)]
    #[must_use]
    pub fn unscoped() -> Self {
        Self {
            declaration: RetryDeclaration::new(),
            attempts: AttemptCount::Reported,
            #[cfg(feature = "tokio")]
            runtime: MainRuntime::try_current(),
            #[cfg(feature = "testing")]
            hooks: Arc::new(TestHooks::detached()),
            #[cfg(feature = "testing")]
            scope_id: 0,
            #[cfg(feature = "testing")]
            subscription: 0,
            #[cfg(feature = "poll-diagnostics")]
            poll: PollDiagnostics::new().register("detached"),
            #[cfg(feature = "otel")]
            destination: OnceLock::new(),
            _context: PhantomData,
        }
    }

    /// Records what the descriptor answered about its count: where it said its broker's is not
    /// one, the retry header counts alone.
    pub(crate) fn answered(&mut self, uncounted: Option<&'static str>) {
        if uncounted.is_some() {
            self.attempts = AttemptCount::Header;
        }
    }

    /// The same context with a declaration on it, as a mount site's `max_attempts(..)` and
    /// `dead_letter(..)` leave it. For tests.
    #[cfg(test)]
    #[cfg(ruststream_alloc)]
    pub(crate) fn declaring(mut self, declaration: RetryDeclaration) -> Self {
        self.declaration = declaration;
        self
    }

    /// An empty delivery context: no declaration. For tests.
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self::unscoped()
    }
}

impl<C> Delivery<C> {
    /// The same context for one dedicated thread: its poll diagnostics sample the thread's
    /// handler on their own.
    #[doc(hidden)]
    #[must_use]
    pub fn on_thread(&self) -> Self {
        Self {
            declaration: self.declaration.clone(),
            attempts: self.attempts,
            #[cfg(feature = "tokio")]
            runtime: self.runtime.clone(),
            #[cfg(feature = "testing")]
            hooks: Arc::clone(&self.hooks),
            #[cfg(feature = "testing")]
            scope_id: self.scope_id,
            #[cfg(feature = "testing")]
            subscription: self.subscription,
            #[cfg(feature = "poll-diagnostics")]
            poll: self.poll.for_thread(),
            #[cfg(feature = "otel")]
            destination: self.destination.clone(),
            _context: PhantomData,
        }
    }
}

#[cfg(feature = "otel")]
impl<C> Delivery<C> {
    /// The `messaging.destination.name` attribute of this subscription, named `subscription`.
    pub(crate) fn destination(&self, subscription: &str) -> &KeyValue {
        self.destination.get_or_init(|| {
            KeyValue::new("messaging.destination.name", Arc::<str>::from(subscription))
        })
    }
}

impl<C> fmt::Debug for Delivery<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delivery")
            .field("declaration", &self.declaration)
            .finish_non_exhaustive()
    }
}

/// Which count of a delivery's attempts a cap reads. One source per subscription, so two counts
/// of different things are never compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptCount {
    /// The broker's where the delivery reports one, the retry header otherwise.
    Reported,
    /// The retry header alone: the subscription's mode keeps no count, whatever its deliveries
    /// report.
    Header,
}

impl AttemptCount {
    /// The broker's count of this delivery, where a cap reads it.
    pub(crate) fn of_broker<M: IncomingMessage>(self, msg: &M) -> Option<u64> {
        match self {
            Self::Reported => msg.redelivery_count(),
            Self::Header => None,
        }
    }
}

/// One delivery, between the stream that yielded it and the settle that consumes it.
///
/// Everything on the path borrows the delivery out of the slot and the settle takes it, so a
/// delivery is copied twice whatever its size: once out of the stream, once into
/// [`ack(self)`](Settle::ack). The futures in between hold a pointer to the slot rather
/// than the value, which is what keeps a pinned dispatch the same size for a 16-byte delivery and
/// a 16-kilobyte one.
///
/// The inside is an `Option` because Rust cannot move a value out of a place its caller owns. A
/// slot is never empty on the dispatch path: the sequential loop's one slot is filled by the poll
/// that takes a delivery off the stream and emptied by the settle, and a pooled worker's is filled
/// where it is declared; taking the delivery is the last thing that happens to it.
#[doc(hidden)]
#[derive(Debug)]
pub struct Slot<M>(Option<M>);

/// What a slot says when it is read after the settle has taken the delivery.
const SETTLED: &str = "the delivery has already been settled";

impl<M> Slot<M> {
    /// The slot holding `msg`.
    #[doc(hidden)]
    pub const fn new(msg: M) -> Self {
        Self(Some(msg))
    }

    /// A slot with nothing in it yet: the sequential loop's own, which the stream fills in place.
    pub(crate) const fn empty() -> Self {
        Self(None)
    }

    /// Puts the next delivery in the slot.
    // Inlined into the stream's poll, which then writes the delivery where the slot is rather than
    // handing it over by value.
    #[inline]
    pub(super) fn fill(&mut self, msg: M) {
        self.0 = Some(msg);
    }

    /// Whether the delivery is still here: no settle has taken it.
    #[cfg(any(feature = "std", feature = "testing"))]
    pub(crate) const fn is_filled(&self) -> bool {
        self.0.is_some()
    }

    /// The delivery, for everything that only reads it.
    ///
    /// # Panics
    ///
    /// Panics once the settle has taken the delivery, which is the last thing the dispatch path
    /// does with a slot.
    pub(crate) fn get(&self) -> &M {
        self.0.as_ref().expect(SETTLED)
    }

    /// The delivery, for the settle that consumes it.
    ///
    /// # Panics
    ///
    /// Panics if called twice; see [`Slot::get`].
    pub(crate) fn take(&mut self) -> M {
        self.0.take().expect(SETTLED)
    }
}

/// What a runner lends a subscription's loop: its publish context and the runner's own handle,
/// held however the runner shares them with the loop's other parts.
#[doc(hidden)]
pub trait Lent<C> {
    /// The runner's handle the loop hands its leftovers to, keeping copies of the subscription's
    /// deliveries where it keeps any.
    type Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>;

    /// The publish context every delivery of the subscription runs under.
    fn delivery(&self) -> &Delivery<C>;

    /// The runner's handle.
    fn host(&self) -> &Self::Host;
}

#[cfg(ruststream_alloc)]
impl<C, Shared: Lent<C>> Lent<C> for Arc<Shared> {
    type Host = Shared::Host;

    #[inline]
    fn delivery(&self) -> &Delivery<C> {
        (**self).delivery()
    }

    #[inline]
    fn host(&self) -> &Self::Host {
        (**self).host()
    }
}

impl<C, Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>> Lent<C>
    for (&Delivery<C>, &Host)
{
    type Host = Host;

    #[inline]
    fn delivery(&self) -> &Delivery<C> {
        self.0
    }

    #[inline]
    fn host(&self) -> &Host {
        self.1
    }
}

// The loop owns its publish context: a one-task runner hands the loop's future straight to its
// join, with no frame of its own around the loop to hold the context the loop would borrow.
impl<C, Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>> Lent<C>
    for (Delivery<C>, &Host)
{
    type Host = Host;

    #[inline]
    fn delivery(&self) -> &Delivery<C> {
        &self.0
    }

    #[inline]
    fn host(&self) -> &Host {
        self.1
    }
}

#[cfg(test)]
#[cfg(ruststream_alloc)]
mod tests {
    use core::future::ready;

    use ruststream_core::__alloc::bytes::BytesMut;
    use ruststream_core::Places;

    use super::super::fixtures::{PlainMessage, Settlement};
    use super::super::{HeadersOnDemand, dispatch};
    use super::*;
    use crate::HeaderSet;
    use crate::context::Context;
    use crate::failure::{DispatchFailure, FailurePolicies};
    use crate::handler::HandlerOutcome;
    use crate::testkit::{Shutdown, Tracked};
    use tokio_util::task::TaskTracker;

    /// A delivery whose size is its own: its `BULK` bytes are held inline, the way a broker's message
    /// holds its record, and it settles through a ready future that drops it, so what a dispatch
    /// future holds of the delivery is the only thing that can make that future grow with `BULK`.
    fn sized<const BULK: usize>() -> PlainMessage<[u8; BULK]> {
        PlainMessage {
            payload: [0; BULK],
            headers: HeaderSet::new(),
            settled: Arc::default(),
            settlement: Settlement::Accepted,
        }
    }

    /// The size of the future one delivery of `BULK` inline bytes is dispatched through.
    fn dispatch_future_size<const BULK: usize>() -> usize {
        let state = ();
        let delivery: Delivery<()> = Delivery::empty();
        let failure = DispatchFailure::new(FailurePolicies::default(), Shutdown::new());
        let mut encode = BytesMut::new();
        let mut slot = Slot::new(sized::<BULK>());
        let host = Tracked(TaskTracker::new());
        let ack_anything =
            |_: &PlainMessage<[u8; BULK]>, _: &mut Context<'_>| ready(HandlerOutcome::ack());
        let ack_anything = Arc::new(ack_anything);
        let dispatching = dispatch(
            &ack_anything,
            &mut slot,
            &mut encode,
            Places::none(),
            "orders",
            &state,
            &delivery,
            &host,
            &failure,
            HeadersOnDemand,
        );
        size_of_val(&dispatching)
    }

    #[test]
    fn the_dispatch_future_holds_a_pointer_to_the_delivery_rather_than_the_delivery() {
        let small = dispatch_future_size::<0>();
        let large = dispatch_future_size::<4096>();

        assert_eq!(
            small, large,
            "the dispatch future grew with the delivery, so it carries the value",
        );
        assert!(
            large < size_of::<PlainMessage<[u8; 4096]>>(),
            "the dispatch future is at least as large as the delivery it dispatches: {large} bytes",
        );
    }
}
