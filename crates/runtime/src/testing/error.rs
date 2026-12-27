//! The error the test harness returns: the dispatch reports it while driving a reaction, and
//! `TestApp` returns it from every step.

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use core::error;
use core::time::Duration;

use thiserror::Error;

/// An error from the test harness.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TestError {
    /// An `on_startup` or `after_startup` lifecycle hook failed while starting the harness.
    #[error("startup hook failed: {0}")]
    Startup(#[source] Box<dyn error::Error + Send + Sync>),
    /// A subscription failed to open while starting the harness.
    #[error("subscription failed: {0}")]
    Subscribe(#[source] Box<dyn error::Error + Send + Sync>),
    /// A reaction did not settle within the step budget (a non-terminating requeue?).
    #[error("the reaction did not settle within {processed} dispatched deliveries")]
    NotQuiescent {
        /// How many deliveries were dispatched before the harness gave up.
        processed: usize,
    },
    /// The app never went idle: a task of it stayed runnable (re-armed its timer, woke itself,
    /// yielded in a loop) for as many turns as the harness allows a wait, so the wait could not
    /// end.
    #[error("the app did not go idle within {turns} turns: a task of it stayed runnable")]
    KeptRunning {
        /// How many turns the harness gave the wait before it gave up.
        turns: usize,
    },
    /// A live reaction did not settle before the deadline: a subscription had not handled what was
    /// published to a destination it reads, or a redelivery that fell due, or a handler was still
    /// running.
    #[error(
        "the live reaction did not settle within {deadline:?}: {}",
        unsettled(subscription.as_deref(), *handled, *expected)
    )]
    NotSettled {
        /// The subscription still owed a delivery, or `None` when every subscription had handled
        /// what it was owed and a handler was still running.
        subscription: Option<String>,
        /// How many deliveries that subscription had handled.
        handled: usize,
        /// How many it was owed: the publishes the harness saw to it, and the redeliveries due.
        /// Where the body of a publish never came, those handled and the publishes still missing,
        /// so a repeated delivery does not hide one.
        expected: usize,
        /// The deadline the harness was started with.
        deadline: Duration,
    },
    /// A broker failed to connect while starting the harness: its in-process transition, or its
    /// `connect` in live mode.
    #[error("broker {broker} failed to connect: {source}")]
    Connect {
        /// The broker's label, or its type for unlabeled brokers.
        broker: String,
        /// The broker's own connect error.
        #[source]
        source: Box<dyn error::Error + Send + Sync>,
    },
    /// A live broker refused a message the test published onto it.
    #[error("broker {broker} refused the test's publish: {source}")]
    Publish {
        /// The broker's label, or its type for unlabeled brokers.
        broker: String,
        /// The broker's own publish error.
        #[source]
        source: Box<dyn error::Error + Send + Sync>,
    },
    /// A publish was attempted after a fail-fast failure tore the service down.
    #[error("publish after the service shut down")]
    ShutDown,
    /// An unscoped [`TestApp::publish`](https://docs.rs/ruststream/latest/ruststream/testing/struct.TestApp.html#method.publish) is ambiguous: more than one broker is registered.
    #[error("more than one broker is registered; address one with broker::<B>() or broker_named()")]
    Ambiguous,
    /// A broker of the app has no in-process mode, so the harness cannot start the app: its type
    /// is not registered with [`register_testable_broker!`](crate::register_testable_broker),
    /// which is what a broker crate does under its `testing` feature.
    ///
    /// In live mode it reports an injection through an untyped handle (the sole broker,
    /// [`broker_named`](https://docs.rs/ruststream/latest/ruststream/testing/struct.TestApp.html#method.broker_named)) onto a broker of such a type: address it with
    /// [`broker`](https://docs.rs/ruststream/latest/ruststream/testing/struct.TestApp.html#method.broker) instead, which publishes through the type's default policy.
    #[error(
        "broker {0} has no in-process mode; enable the `testing` feature of the crate that \
         provides it in `[dev-dependencies]`"
    )]
    NoTransport(String),
    /// [`TestApp::start_live`](https://docs.rs/ruststream/latest/ruststream/testing/struct.TestApp.html#method.start_live) was called on a paused clock. A network client's timeouts would
    /// fire at once against it, so a live test runs on the real clock.
    #[error(
        "the clock is paused, and a live test runs against brokers on the real clock; drop \
         `start_paused` / `tokio::time::pause()` from this test, or start it in process with \
         `TestApp::start`"
    )]
    PausedClock,
    /// The app stopped on an error of its own while the harness ran it: a subscription failed
    /// under a fail-fast policy, say.
    #[error("the app stopped on an error: {0}")]
    Failed(#[source] Box<dyn error::Error + Send + Sync>),
    /// The app did not finish its shutdown: work it holds waits on something that neither the
    /// app nor the clock wakes.
    #[error(
        "the app did not finish its shutdown: work it holds waits on something that neither the \
         app nor the clock wakes"
    )]
    Stalled,
    /// A stand-in names a broker type the app does not have, or has more than once.
    #[error("{}", stand_in_broker(broker, *count))]
    StandInBroker {
        /// The broker's type name, as the stand-in named it.
        broker: String,
        /// How many brokers of that type the app has.
        count: usize,
    },
    /// A stand-in names a label the app does not give, or one it gives a broker of another type.
    #[error("{}", stand_in_label(label, broker, found.as_deref()))]
    StandInLabel {
        /// The label, as the stand-in named it.
        label: String,
        /// The broker's type name, as the stand-in named it.
        broker: String,
        /// The type name of the broker the app registers under the label, if it gives the label.
        found: Option<String>,
    },
    /// The message failed to encode for publishing.
    #[error("failed to encode the message: {0}")]
    Encode(String),
}

/// The message of [`TestError::StandInBroker`].
fn stand_in_broker(broker: &str, count: usize) -> String {
    if count == 0 {
        return format!(
            "a stand-in names the broker {broker}, which the app does not have: name a broker type \
             the app registers with with_broker"
        );
    }
    format!(
        "a stand-in names the broker {broker}, which the app has {count} times: name one with \
         broker_named(label) where the app labels its brokers with with_broker_labeled, else give \
         them types of their own (an embedded app cannot label)"
    )
}

/// The message of [`TestError::StandInLabel`].
fn stand_in_label(label: &str, broker: &str, found: Option<&str>) -> String {
    found.map_or_else(
        || {
            format!(
                "a stand-in names the broker {label:?}, and the app has no broker with that \
                 label: name a label the app gives with with_broker_labeled"
            )
        },
        |found| {
            format!(
                "a stand-in names the broker {label:?} as {broker}, and the app registers {found} \
                 under that label: name that type, or the label of a {broker}"
            )
        },
    )
}

/// What a live settle was still waiting on at its deadline, for [`TestError::NotSettled`].
fn unsettled(subscription: Option<&str>, handled: usize, expected: usize) -> String {
    subscription.map_or_else(
        || "a handler was still running".to_owned(),
        |name| format!("subscription {name:?} handled {handled} of {expected} deliveries"),
    )
}
