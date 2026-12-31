//! The app's brokers as the harness holds them, and the transport they were connected to.

use std::any::TypeId;
use std::time::Duration;

use ruststream_runtime::ConnectedLifecycle;
use ruststream_runtime_tokio::Quiescence;

use ruststream_runtime::testing::{Coordinator, LiveSubscription};
use ruststream_runtime::testing::{TestError, TestableBroker, TestableRegistration};

use super::busy::until_idle;

/// One broker of the app under test: its label, its erased connected handle (for type/label
/// addressing), and its type's registration, when a broker crate made one. In process every broker
/// has one, since it connected through it.
pub(crate) struct BrokerEntry {
    pub(super) label: Option<String>,
    pub(super) lifecycle: Box<dyn ConnectedLifecycle>,
    pub(super) registration: Option<&'static TestableRegistration>,
}

impl BrokerEntry {
    /// The broker's `TestableBroker` view, recovered from the erased handle via its registration.
    pub(super) fn testable(&self) -> Option<&dyn TestableBroker> {
        self.registration?.resolve(self.lifecycle.as_any())
    }

    /// The name used to address this broker in diagnostics: its label, else its broker type name.
    pub(super) fn display(&self) -> String {
        self.label
            .clone()
            .unwrap_or_else(|| self.lifecycle.name().to_owned())
    }
}

/// How a broker the harness has no registration for is taken to route: to every subscription of
/// the destination's name.
fn same_names(destination: &str, subscriptions: &[&str]) -> Vec<usize> {
    subscriptions
        .iter()
        .enumerate()
        .filter(|(_, name)| **name == destination)
        .map(|(position, _)| position)
        .collect()
}

/// The registration of the broker type `broker`, or `None` when no crate registered one with
/// [`register_testable_broker!`](crate::register_testable_broker) and the type did not enroll
/// itself.
pub(super) fn registration_of(broker: TypeId) -> Option<&'static TestableRegistration> {
    TestableRegistration::lookup(broker)
}

/// Which transport the harness connected the app's brokers to.
///
/// A run-time value rather than a type parameter: every method of the harness has a meaning in
/// both modes, so nothing is closed off by it.
#[derive(Debug)]
pub(crate) enum Mode {
    /// Each broker through its in-process transition: the transports count what is in flight, so
    /// a settle waits for that count to reach zero.
    InProcess,
    /// Each broker through its `connect`, against a running stand.
    Live {
        /// How long a settle waits for the reaction.
        deadline: Duration,
        /// The app's subscriptions, which a settle waits on.
        subscriptions: Vec<LiveSubscription>,
    },
}

impl Mode {
    /// Waits for the reaction the harness can see to settle: the in-process transports' count
    /// reaching zero, or, live, every subscription having handled what it is owed.
    ///
    /// A panic a test's hook raised meanwhile is raised again here, in the test's own task.
    pub(crate) async fn settle(
        &self,
        coordinator: &Coordinator,
        brokers: &[BrokerEntry],
        quiescence: &Quiescence,
    ) -> Result<(), TestError> {
        let settled = until_idle(quiescence, self.reaction(coordinator, brokers))
            .await
            .and_then(|settled| settled);
        coordinator.hooks().raise_failure();
        settled
    }

    async fn reaction(
        &self,
        coordinator: &Coordinator,
        brokers: &[BrokerEntry],
    ) -> Result<(), TestError> {
        match self {
            Self::InProcess => coordinator.drive().await,
            Self::Live {
                deadline,
                subscriptions,
            } => {
                // Each broker routes its own publishes: the harness asks it, and knows no routing
                // but equal names for a broker it has no registration for.
                let routing = |scope_id: usize, destination: &str, names: &[&str]| {
                    brokers[scope_id].testable().map_or_else(
                        || same_names(destination, names),
                        |broker| broker.routes(destination, names),
                    )
                };
                coordinator
                    .settle_live(subscriptions, &routing, *deadline)
                    .await
            }
        }
    }
}
