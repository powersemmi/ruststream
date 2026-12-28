//! The heap form of the tokens: the connected form is shared through a counted pointer.

use alloc::boxed::Box;
use alloc::rc::Rc;
use core::cell::RefCell;
use core::fmt;

#[cfg(feature = "testing")]
use ruststream_core::pairing::pairs_against;
use ruststream_core::{Broker, Connected, ConnectedBroker, PairError, PublishPolicy};

use crate::mounts::{ConnectSlot, Registration};

/// Where an app puts a broker's connected form for the tokens bound to it.
#[doc(hidden)]
pub struct BindSlot<B: Broker>(Rc<RefCell<Option<Rc<B::Connected>>>>);

impl<B: Broker> fmt::Debug for BindSlot<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BindSlot").finish_non_exhaustive()
    }
}

impl<B: Broker> Clone for BindSlot<B> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<B: Broker> ConnectSlot<B> for BindSlot<B> {
    fn fill(&self, connected: &Rc<B::Connected>) {
        *self.0.borrow_mut() = Some(Rc::clone(connected));
    }

    fn empty(&self) {
        self.0.borrow_mut().take();
    }
}

/// A broker wrapped for token minting before registration.
///
/// Pass the wrapper itself to [`EmbeddedApp::with_broker`](crate::EmbeddedApp::with_broker). A
/// token whose broker never registers fails at pairing with a clear error.
///
/// # Examples
///
/// ```
/// use ruststream_memory::local::{LocalMemoryBroker, LocalMemoryPublish};
/// use ruststream_runtime_embassy::{Bindable, EmbeddedApp, Mounts};
///
/// /// The relay: the actuators' bus is registered through a wrapper, so a scope of the sensors'
/// /// bus can hold a token that publishes to it.
/// fn app(sensors: LocalMemoryBroker<4>, actuators: LocalMemoryBroker<2>) -> EmbeddedApp<impl Mounts> {
///     let actuators = Bindable::new(actuators);
///     let to_actuators = actuators.bind(LocalMemoryPublish);
///     # let _ = &to_actuators;
///     EmbeddedApp::new()
///         .with_broker(actuators, |b| b)
///         .with_broker(sensors, |b| b)
/// }
/// # let _ = app(LocalMemoryBroker::new(), LocalMemoryBroker::new());
/// ```
pub struct Bindable<B: Broker> {
    broker: B,
    slot: BindSlot<B>,
}

impl<B: Broker> fmt::Debug for Bindable<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bindable").finish_non_exhaustive()
    }
}

impl<B: Broker> Bindable<B> {
    /// Wraps `broker`.
    #[must_use]
    pub fn new(broker: B) -> Self {
        Self {
            broker,
            slot: BindSlot(Rc::new(RefCell::new(None))),
        }
    }

    /// Mints a token that publishes through `source` against this broker.
    ///
    /// # Examples
    ///
    /// See [`Bindable`].
    #[must_use]
    pub fn bind<S>(&self, source: S) -> Bound<B, S> {
        Bound {
            slot: self.slot.clone(),
            source,
        }
    }
}

impl<B: Broker + 'static> Registration for Bindable<B> {
    type Broker = B;
    type Slot = BindSlot<B>;

    fn into_parts(self) -> (B, BindSlot<B>) {
        (self.broker, self.slot)
    }
}

/// A publish policy bound to a concrete broker of the app, minted by [`Bindable::bind`].
///
/// It implements [`PublishPolicy`] against any connected broker by ignoring it and pairing
/// against its own.
pub struct Bound<B: Broker, S> {
    slot: BindSlot<B>,
    source: S,
}

impl<B: Broker, S: fmt::Debug> fmt::Debug for Bound<B, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bound")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl<B: Broker, S: Clone> Clone for Bound<B, S> {
    fn clone(&self) -> Self {
        Self {
            slot: self.slot.clone(),
            source: self.source.clone(),
        }
    }
}

impl<C, B, S> PublishPolicy<C> for Bound<B, S>
where
    C: ConnectedBroker,
    B: Broker + 'static,
    S: PublishPolicy<Connected<B>>,
{
    type Live = S::Live;

    async fn pair(self, _connected: &C) -> Result<Self::Live, PairError> {
        let connected = self.slot.0.borrow().clone().ok_or_else(|| {
            PairError::from_boxed(Box::from(
                "the token's broker is not connected: pairing happens after startup connects \
                 every registered broker",
            ))
        })?;
        // The token's publisher publishes to its own broker, whatever scope pairs it.
        #[cfg(feature = "testing")]
        pairs_against(connected.as_ref());
        self.source.pair(connected.as_ref()).await
    }
}

#[cfg(test)]
mod tests {
    use alloc::format;
    use core::convert::Infallible;
    use core::future::ready;
    use core::ptr;

    use embassy_futures::block_on;
    use ruststream_memory::local::{LocalMemoryBroker, LocalMemoryPublish};

    use super::*;
    use crate::frames::{FrameBroker, FrameConnected, Frames, Settlements};

    /// A policy whose live form is the address of the connected form it paired against.
    #[derive(Clone)]
    struct Address;

    impl PublishPolicy<FrameConnected> for Address {
        type Live = usize;

        fn pair(
            self,
            connected: &FrameConnected,
        ) -> impl Future<Output = Result<usize, PairError>> {
            ready(Ok(ptr::from_ref(connected) as usize))
        }
    }

    fn broker() -> FrameBroker {
        let frames: &'static Frames = Box::leak(Box::new(Frames::new()));
        let settled: &'static Settlements = Box::leak(Box::new(Settlements::new()));
        FrameBroker::new(frames, settled)
    }

    fn connected(broker: FrameBroker) -> FrameConnected {
        let connected: Result<FrameConnected, Infallible> = block_on(broker.connect());
        let Ok(connected) = connected;
        connected
    }

    /// Connects a broker the way the app does and returns what it holds, with the token's side.
    fn connect(bindable: Bindable<FrameBroker>) -> (Rc<FrameConnected>, BindSlot<FrameBroker>) {
        let (broker, slot) = bindable.into_parts();
        let held = Rc::new(connected(broker));
        slot.fill(&held);
        (held, slot)
    }

    #[test]
    fn a_wrapper_its_token_and_its_slot_print_without_the_broker() {
        let actuators = Bindable::new(LocalMemoryBroker::<2>::new());
        let token = actuators.bind(LocalMemoryPublish);

        assert_eq!(format!("{actuators:?}"), "Bindable { .. }");
        assert_eq!(
            format!("{token:?}"),
            "Bound { source: LocalMemoryPublish, .. }"
        );
        let (_broker, slot) = actuators.into_parts();
        assert_eq!(format!("{slot:?}"), "BindSlot { .. }");
    }

    /// A token is cloned into every mount that publishes through it, and each copy reads the slot
    /// the wrapper fills at start.
    #[test]
    fn a_cloned_token_pairs_against_the_connected_form_its_wrappers_slot_holds() {
        let bindable = Bindable::new(broker());
        let token = bindable.bind(Address);
        let copy = token.clone();
        let (held, _slot) = connect(bindable);
        // The scope that pairs the token is another broker's: the token ignores its form.
        let scope = connected(broker());

        let through_copy = block_on(PublishPolicy::pair(copy, &scope));
        let through_token = block_on(PublishPolicy::pair(token, &scope));

        let own = Rc::as_ptr(&held) as usize;
        assert_eq!(through_copy.ok(), Some(own), "the copy");
        assert_eq!(
            through_token.ok(),
            Some(own),
            "the token it was cloned from"
        );
    }

    #[test]
    fn a_token_pairs_with_an_error_before_its_broker_connected() {
        let bindable = Bindable::new(broker());
        let token = bindable.bind(Address);
        let scope = connected(broker());

        assert!(block_on(PublishPolicy::pair(token, &scope)).is_err());
    }

    #[test]
    fn releasing_the_connected_form_empties_the_slot() {
        let bindable = Bindable::new(broker());
        let token = bindable.bind(Address);
        let (_held, slot) = connect(bindable);

        slot.empty();

        let scope = connected(broker());
        assert!(
            block_on(PublishPolicy::pair(token, &scope)).is_err(),
            "a token pairs with nothing once the broker is shut down"
        );
    }
}
