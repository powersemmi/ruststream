//! [`EmbeddedApp`]: a device service's app, its brokers, mounts, state and hooks in its type, run
//! as one future on the task that awaits it.

// The app's future holds brokers, subscriptions and handlers that are not `Send`: it runs on the
// one embassy task that awaits it.
#![allow(clippy::future_not_send)]

#[cfg(ruststream_alloc)]
use alloc::sync::Arc;
use core::error::Error as StdError;
use core::pin::pin;

use futures::future::{Either, join3, select};
#[cfg(feature = "testing")]
use ruststream_core::MaybeSendSync;
#[cfg(feature = "testing")]
use ruststream_runtime::testing::InProcessRun;
use ruststream_runtime::{
    Balance, BoxError, Identity, LocalPipeline, MountChain, Router, RunRoutes,
};
use thiserror::Error;

use crate::control::{Control, LoopSignal};
use crate::hooks::{HookList, Hooks, NoHooks};
use crate::host::AppHost;
#[cfg(feature = "testing")]
use crate::in_process::{StartInProcess, start_with_stand_ins};
use ruststream_core::diag::Logger;

use crate::mounts::{BrokerMount, CloseAll, Registration, StartMounts};
#[cfg(feature = "testing")]
use crate::stand_ins::StandInList;

/// The router a broker's scope hands the closure of [`EmbeddedApp::with_broker`].
///
/// # Examples
///
/// A scope written as a function of its own:
///
/// ```
/// use ruststream_memory::local::LocalMemoryBroker;
/// use ruststream_runtime_embassy::{EmbeddedApp, Mounts, Scope};
///
/// type Bus = LocalMemoryBroker<4>;
///
/// /// The bus's mounts, kept apart from the app.
/// fn mounts(b: Scope<Bus>) -> Scope<Bus> {
///     b
/// }
///
/// fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(bus, mounts)
/// }
/// # let _ = app(Bus::new());
/// ```
pub type Scope<B> = Router<B, (), (), Identity, LocalPipeline>;

/// A device service's app: its brokers with their mounts, its state and its lifecycle hooks, all
/// in its type.
///
/// It runs as one future on the embassy task that awaits [`run`](Self::run): the future connects
/// every broker, opens every subscription, joins their loops, and shuts the brokers down once
/// the app's [`Control`] asks it to stop. Nothing is boxed or erased; the subscriptions' loops
/// allocate nothing per delivery.
///
/// # Examples
///
/// A firmware's app over the local bus, run by its own task until a button stops it:
///
/// ```
/// use core::convert::Infallible;
/// use core::future::ready;
///
/// use ruststream_memory::local::{LocalMemoryBroker, LocalMemorySource};
/// use ruststream_runtime::{Context, Deserialized, Input, Handle, SoloDeserialized, subscriber};
/// use ruststream_runtime_embassy::{Control, EmbeddedApp, Mounts};
///
/// /// A reading, as the sensor sends it: the frame's bytes.
/// struct Reading<'a>(&'a [u8]);
///
/// impl Deserialized for Reading<'_> {
///     type Output<'a> = Reading<'a>;
///     type Error = Infallible;
///
///     fn from_payload(payload: &[u8]) -> Result<Reading<'_>, Infallible> {
///         Ok(Reading(payload))
///     }
/// }
///
/// impl Input for Reading<'_> {
///     type Axis = SoloDeserialized<Reading<'static>>;
/// }
///
/// /// Logs every reading.
/// struct OnReading;
///
/// impl Handle<Reading<'_>> for OnReading {
///     fn handle(
///         &self,
///         reading: &Reading<'_>,
///         _outs: &(),
///         _ctx: &mut Context<'_>,
///     ) -> impl Future<Output = Result<(), ruststream_runtime::HandlerOutcome>> {
///         log::info!("reading, {} bytes", reading.0.len());
///         ready(Ok(()))
///     }
/// }
///
/// type Bus = LocalMemoryBroker<4>;
///
/// fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(bus, |b| {
///         b.include(subscriber(LocalMemorySource::new("sensors/temp"), OnReading).build())
///     })
/// }
///
/// static CONTROL: Control = Control::new();
///
/// // The app's task in a firmware: `#[embassy_executor::task] async fn run_app(bus: Bus)`.
/// async fn run_app(bus: Bus) {
///     if let Err(err) = app(bus).run(&CONTROL).await {
///         log::error!("the app stopped on an error: {err}");
///     }
/// }
/// # use embassy_executor as _;
/// # CONTROL.stop();
/// # embassy_futures::block_on(run_app(Bus::new()));
/// ```
///
/// The same app written with the attributes. Its handler holds a value that is not `Send` across
/// the publish, which the embedded runner allows while the facade's `tokio` and `compio` features
/// are both off:
///
/// ```
/// use std::rc::Rc;
///
/// use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
/// use ruststream::prelude::*;
/// use ruststream::runtime::{EmbeddedApp, Mounts};
///
/// #[derive(Deserialized)]
/// struct Level<'a>(&'a [u8]);
///
/// #[derive(Outgoing, Serialized)]
/// #[outgoing(name = "alerts")]
/// struct Alert(Vec<u8>);
///
/// #[derive(OutSlot)]
/// #[publishes(Alert)]
/// struct Alerts;
///
/// #[subscriber(LocalMemorySource::new("levels"))]
/// async fn on_level(level: &Level<'_>, Out(alerts): Out<impl Publisher, Alerts>) -> HandlerOutcome {
///     // Held across the publish: the future is not `Send`, and on this runtime it need not be.
///     let seen = Rc::new(level.0.to_vec());
///     match alerts.message(&Alert(seen.to_vec())).publish().await {
///         Ok(()) => HandlerOutcome::ack(),
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// #[ruststream::app(runtime = embassy)]
/// fn app(bus: LocalMemoryBroker<8>) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(bus, |b| b.include(on_level).out(Alerts, LocalMemoryPublish))
/// }
/// # // The app's task stands beside the builder, so both are items of the crate.
/// # fn main() {}
/// ```
#[derive(Debug)]
#[must_use = "an app does nothing until it runs"]
pub struct EmbeddedApp<M> {
    logger: Option<fn()>,
    mounts: M,
}

/// What an [`EmbeddedApp`] holds: its state, its brokers with their routes, and its hooks.
#[doc(hidden)]
#[derive(Debug)]
pub struct Parts<State, Brokers, AppHooks> {
    state: State,
    brokers: Brokers,
    hooks: AppHooks,
}

impl EmbeddedApp<Parts<(), (), NoHooks>> {
    /// An app with no broker, no state and no hooks.
    pub const fn new() -> Self {
        Self {
            logger: None,
            mounts: Parts {
                state: (),
                brokers: (),
                hooks: Hooks {
                    after_startup: (),
                    on_shutdown: (),
                    after_shutdown: (),
                },
            },
        }
    }
}

impl Default for EmbeddedApp<Parts<(), (), NoHooks>> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Brokers> EmbeddedApp<Parts<(), Brokers, NoHooks>> {
    /// Gives the app a state its handlers read through the `State` extractor and its hooks
    /// receive.
    ///
    /// It is set before any hook, because a hook is written against the state's type.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_memory::local::LocalMemoryBroker;
    /// use ruststream_runtime_embassy::{Control, EmbeddedApp, Mounts};
    ///
    /// /// What the device's handlers share.
    /// struct Device {
    ///     serial: u32,
    /// }
    ///
    /// fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    ///     EmbeddedApp::new()
    ///         .with_state(Device { serial: 7 })
    ///         .with_broker(bus, |b| b)
    ///         .after_startup(async |device: std::sync::Arc<Device>| {
    ///             log::info!("up, serial {}", device.serial);
    ///             Ok::<(), core::fmt::Error>(())
    ///         })
    /// }
    /// # static CONTROL: Control = Control::new();
    /// # CONTROL.stop();
    /// # embassy_futures::block_on(app(LocalMemoryBroker::new()).run(&CONTROL)).unwrap();
    /// ```
    pub fn with_state<State>(self, state: State) -> EmbeddedApp<Parts<State, Brokers, NoHooks>> {
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers: self.mounts.brokers,
                hooks: self.mounts.hooks,
            },
        }
    }
}

impl<State, Brokers, AfterStartup, OnShutdown, AfterShutdown>
    EmbeddedApp<Parts<State, Brokers, Hooks<AfterStartup, OnShutdown, AfterShutdown>>>
{
    /// Adds `broker` with the routes `mount` returns.
    ///
    /// The closure takes the broker's scope, a local [`Router`], by value and returns the chain
    /// it built: `|b| b.include(a).out_reply(policy).include(b)`. Each call adds a broker; they
    /// connect in the order they were added. Nothing connects until the app runs.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_memory::local::LocalMemoryBroker;
    /// use ruststream_runtime_embassy::{EmbeddedApp, Mounts};
    ///
    /// /// The board's two buses: the sensors' and the actuators'.
    /// fn app(sensors: LocalMemoryBroker<8>, actuators: LocalMemoryBroker<2>) -> EmbeddedApp<impl Mounts> {
    ///     EmbeddedApp::new()
    ///         .with_broker(sensors, |b| b)
    ///         .with_broker(actuators, |b| b)
    /// }
    /// # let _ = app(LocalMemoryBroker::new(), LocalMemoryBroker::new());
    /// ```
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn with_broker<Enrolled, Mount, Chain>(
        self,
        broker: Enrolled,
        mount: Mount,
    ) -> EmbeddedApp<
        Parts<
            State,
            (
                BrokerMount<Enrolled::Broker, Chain::Routes, Enrolled::Slot>,
                Brokers,
            ),
            Hooks<AfterStartup, OnShutdown, AfterShutdown>,
        >,
    >
    where
        Enrolled: Registration,
        Mount: FnOnce(Scope<Enrolled::Broker>) -> Chain,
        Chain: MountChain,
    {
        let (broker, slot) = broker.into_parts();
        let routes = mount(Router::local()).finish();
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers: (
                    BrokerMount {
                        broker,
                        routes,
                        slot,
                    },
                    brokers,
                ),
                hooks,
            },
        }
    }

    #[cfg(ruststream_alloc)]
    /// Adds a hook called once every subscription is open, beside the running subscriptions;
    /// an error stops the app and [`run`](Self::run) returns it.
    ///
    /// # Examples
    ///
    /// See [`with_state`](EmbeddedApp::with_state).
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn after_startup<Hook, Fut, E>(
        self,
        hook: Hook,
    ) -> EmbeddedApp<Parts<State, Brokers, Hooks<(AfterStartup, Hook), OnShutdown, AfterShutdown>>>
    where
        Hook: FnOnce(Arc<State>) -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: StdError + Send + Sync + 'static,
    {
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers,
                hooks: Hooks {
                    after_startup: (hooks.after_startup, hook),
                    on_shutdown: hooks.on_shutdown,
                    after_shutdown: hooks.after_shutdown,
                },
            },
        }
    }

    #[cfg(not(ruststream_alloc))]
    /// The hook borrows the app's state: `async |state: &State| ..`.
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn after_startup<Hook, E>(
        self,
        hook: Hook,
    ) -> EmbeddedApp<Parts<State, Brokers, Hooks<(AfterStartup, Hook), OnShutdown, AfterShutdown>>>
    where
        Hook: AsyncFnOnce(&State) -> Result<(), E>,
        E: StdError + Send + Sync + 'static,
    {
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers,
                hooks: Hooks {
                    after_startup: (hooks.after_startup, hook),
                    on_shutdown: hooks.on_shutdown,
                    after_shutdown: hooks.after_shutdown,
                },
            },
        }
    }

    #[cfg(ruststream_alloc)]
    /// Adds a hook called once every subscription has stopped, while the brokers are still
    /// connected; an error is logged.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_memory::local::LocalMemoryBroker;
    /// use ruststream_runtime_embassy::{EmbeddedApp, Mounts};
    ///
    /// fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    ///     EmbeddedApp::new()
    ///         .with_broker(bus, |b| b)
    ///         .on_shutdown(async |_state| {
    ///             log::info!("flushing the log");
    ///             Ok::<(), core::fmt::Error>(())
    ///         })
    /// }
    /// # let _ = app(LocalMemoryBroker::new());
    /// ```
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn on_shutdown<Hook, Fut, E>(
        self,
        hook: Hook,
    ) -> EmbeddedApp<Parts<State, Brokers, Hooks<AfterStartup, (OnShutdown, Hook), AfterShutdown>>>
    where
        Hook: FnOnce(Arc<State>) -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: StdError + Send + Sync + 'static,
    {
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers,
                hooks: Hooks {
                    after_startup: hooks.after_startup,
                    on_shutdown: (hooks.on_shutdown, hook),
                    after_shutdown: hooks.after_shutdown,
                },
            },
        }
    }

    #[cfg(not(ruststream_alloc))]
    /// The hook borrows the app's state: `async |state: &State| ..`.
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn on_shutdown<Hook, E>(
        self,
        hook: Hook,
    ) -> EmbeddedApp<Parts<State, Brokers, Hooks<AfterStartup, (OnShutdown, Hook), AfterShutdown>>>
    where
        Hook: AsyncFnOnce(&State) -> Result<(), E>,
        E: StdError + Send + Sync + 'static,
    {
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers,
                hooks: Hooks {
                    after_startup: hooks.after_startup,
                    on_shutdown: (hooks.on_shutdown, hook),
                    after_shutdown: hooks.after_shutdown,
                },
            },
        }
    }

    #[cfg(ruststream_alloc)]
    /// Adds a hook called once every broker has shut down; an error is logged.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream_memory::local::LocalMemoryBroker;
    /// use ruststream_runtime_embassy::{EmbeddedApp, Mounts};
    ///
    /// fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    ///     EmbeddedApp::new()
    ///         .with_broker(bus, |b| b)
    ///         .after_shutdown(async |_state| {
    ///             log::info!("radio off");
    ///             Ok::<(), core::fmt::Error>(())
    ///         })
    /// }
    /// # let _ = app(LocalMemoryBroker::new());
    /// ```
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn after_shutdown<Hook, Fut, E>(
        self,
        hook: Hook,
    ) -> EmbeddedApp<Parts<State, Brokers, Hooks<AfterStartup, OnShutdown, (AfterShutdown, Hook)>>>
    where
        Hook: FnOnce(Arc<State>) -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: StdError + Send + Sync + 'static,
    {
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers,
                hooks: Hooks {
                    after_startup: hooks.after_startup,
                    on_shutdown: hooks.on_shutdown,
                    after_shutdown: (hooks.after_shutdown, hook),
                },
            },
        }
    }

    #[cfg(not(ruststream_alloc))]
    /// The hook borrows the app's state: `async |state: &State| ..`.
    #[allow(clippy::type_complexity)] // the app's own type, which the caller names as `impl Mounts`
    pub fn after_shutdown<Hook, E>(
        self,
        hook: Hook,
    ) -> EmbeddedApp<Parts<State, Brokers, Hooks<AfterStartup, OnShutdown, (AfterShutdown, Hook)>>>
    where
        Hook: AsyncFnOnce(&State) -> Result<(), E>,
        E: StdError + Send + Sync + 'static,
    {
        let Parts {
            state,
            brokers,
            hooks,
        } = self.mounts;
        EmbeddedApp {
            logger: self.logger,
            mounts: Parts {
                state,
                brokers,
                hooks: Hooks {
                    after_startup: hooks.after_startup,
                    on_shutdown: hooks.on_shutdown,
                    after_shutdown: (hooks.after_shutdown, hook),
                },
            },
        }
    }
}

impl<M> EmbeddedApp<M> {
    /// Selects the logger the framework reports through, when the app runs and before its brokers
    /// connect.
    ///
    /// Nothing is reported until an app selects one. The selection is process-wide, like the
    /// `log` crate's: two apps in one process share one logger, and the last to start decides.
    /// Each logger hands an event to its backend, whose level filter decides what shows.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "log")]
    /// # {
    /// use ruststream_core::diag::LogLogger;
    /// use ruststream_memory::local::LocalMemoryBroker;
    /// use ruststream_runtime_embassy::{EmbeddedApp, Mounts};
    ///
    /// fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    ///     EmbeddedApp::new().logger(LogLogger).with_broker(bus, |b| b)
    /// }
    /// # let _ = app(LocalMemoryBroker::new());
    /// # }
    /// ```
    pub fn logger<L: Logger>(mut self, _logger: L) -> Self {
        self.logger = Some(L::select);
        self
    }
}

impl<M: Mounts> EmbeddedApp<M> {
    /// Runs the app until `control` asks it to stop or a subscription fails it.
    ///
    /// Connects every broker and opens every subscription (health `Starting`), runs them joined
    /// (`Running`), and once a stop is asked for lets each subscription finish the delivery it
    /// holds and the retries it keeps, then shuts every broker down (`Stopped`). A failure at
    /// any point leaves the health at `Failed`.
    ///
    /// # Errors
    ///
    /// A broker that did not connect, a subscription the broker refused, a failing
    /// `after_startup` hook, or a subscription that failed under a fail-fast policy.
    ///
    /// # Examples
    ///
    /// See [`EmbeddedApp`].
    pub fn run(self, control: &Control) -> impl Future<Output = Result<(), RunError>> {
        if let Some(select) = self.logger {
            select();
        }
        self.mounts.run_app(control)
    }

    /// Runs the app with every broker connected in process and noted in `run`: the test
    /// harness's run of the production app. Once every broker is connected, `state` turns the
    /// app's state into the one its handlers read: the app's own, or a state the test builds. The
    /// `stand_ins` open before the app's own routes and run beside them.
    ///
    /// # Errors
    ///
    /// As [`run`](Self::run).
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn run_in_process<Swap>(
        self,
        control: &Control,
        run: &InProcessRun,
        state: Swap,
        stand_ins: StandInList<M::State>,
    ) -> impl Future<Output = Result<(), RunError>>
    where
        Swap: FnOnce(M::State) -> M::State,
    {
        if let Some(select) = self.logger {
            select();
        }
        self.mounts.run_in_process(control, run, state, stand_ins)
    }
}

/// The content of an [`EmbeddedApp`]: its brokers with their mounts, its state and its hooks.
///
/// A function that builds the app returns `EmbeddedApp<impl Mounts>`, so its type stays the
/// compiler's to name.
///
/// # Examples
///
/// See [`EmbeddedApp`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an app the embedded runner runs",
    note = "every broker of the app opens its routes on the one-task runner, and every hook \
            takes the app's state as `Arc<State>`"
)]
pub trait Mounts {
    /// The state the app's handlers read: the one [`EmbeddedApp::with_state`] set, `()` without
    /// one. A function that builds the app names it as `EmbeddedApp<impl Mounts<State = ..>>`
    /// for a test that hands the app a state of its own.
    #[cfg(not(feature = "testing"))]
    type State;

    /// The state the app's handlers read: the one [`EmbeddedApp::with_state`] set, `()` without
    /// one. A function that builds the app names it as `EmbeddedApp<impl Mounts<State = ..>>`
    /// for a test that hands the app a state of its own.
    // Why the bound under `testing` alone: a test mounts stand-ins on an app whose state type it
    // cannot see, and a stand-in's handler reads that state.
    #[cfg(feature = "testing")]
    type State: MaybeSendSync;

    /// Runs the app; [`EmbeddedApp::run`] is the call.
    #[doc(hidden)]
    fn run_app(self, control: &Control) -> impl Future<Output = Result<(), RunError>>;

    /// Runs the app with every broker connected in process, noted in `run`: the test harness's
    /// run of the production app.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    fn run_in_process<Swap>(
        self,
        control: &Control,
        run: &InProcessRun,
        state: Swap,
        stand_ins: StandInList<Self::State>,
    ) -> impl Future<Output = Result<(), RunError>>
    where
        Swap: FnOnce(Self::State) -> Self::State;
}

/// What the state of an app is: any type in production, and one a test's stand-ins can read under
/// the `testing` feature.
#[cfg(not(feature = "testing"))]
#[doc(hidden)]
pub trait AppState {}

#[cfg(not(feature = "testing"))]
impl<State> AppState for State {}

/// What the state of an app is: any type in production, and one a test's stand-ins can read under
/// the `testing` feature.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub trait AppState: MaybeSendSync {}

#[cfg(feature = "testing")]
impl<State: MaybeSendSync> AppState for State {}

/// The app's broker list, balanced: what starts it in production and, under the `testing`
/// feature, in process.
#[cfg(not(feature = "testing"))]
#[doc(hidden)]
pub trait AppBrokers<State>: StartMounts<State> {}

#[cfg(not(feature = "testing"))]
impl<State, Tree: StartMounts<State>> AppBrokers<State> for Tree {}

/// The app's broker list, balanced: what starts it in production and, under the `testing`
/// feature, in process.
// Why the in-process start is a bound of every app under `testing`: a function that builds the app
// returns `EmbeddedApp<impl Mounts>`, so the harness reaches the app through `Mounts` alone and
// can name no other bound on it.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub trait AppBrokers<State>: StartMounts<State> + StartInProcess<State> {}

#[cfg(feature = "testing")]
impl<State, Tree: StartMounts<State> + StartInProcess<State>> AppBrokers<State> for Tree {}

impl<State, Brokers, AfterStartup, OnShutdown, AfterShutdown> Mounts
    for Parts<State, Brokers, Hooks<AfterStartup, OnShutdown, AfterShutdown>>
where
    State: AppState,
    Brokers: Balance<Tree: AppBrokers<State>>,
    AfterStartup: HookList<State>,
    OnShutdown: HookList<State>,
    AfterShutdown: HookList<State>,
{
    type State = State;

    fn run_app(self, control: &Control) -> impl Future<Output = Result<(), RunError>> {
        let Self {
            state,
            brokers,
            hooks,
        } = self;
        serve(move || state, hooks, control, brokers.balance().start())
    }

    #[cfg(feature = "testing")]
    fn run_in_process<Swap>(
        self,
        control: &Control,
        run: &InProcessRun,
        swap: Swap,
        stand_ins: StandInList<State>,
    ) -> impl Future<Output = Result<(), RunError>>
    where
        Swap: FnOnce(State) -> State,
    {
        let Self {
            state,
            brokers,
            hooks,
        } = self;
        serve(
            move || swap(state),
            hooks,
            control,
            start_with_stand_ins(brokers.balance(), run, stand_ins, control),
        )
    }
}

/// The app's run once its brokers start through `started`: the subscriptions joined with the
/// detached work and the `after_startup` hooks, then the shutdown hooks and the brokers' shutdown.
/// The state is `state`'s, made once every broker is connected.
async fn serve<State, Connections, Opened, AfterStartup, OnShutdown, AfterShutdown>(
    state: impl FnOnce() -> State,
    hooks: Hooks<AfterStartup, OnShutdown, AfterShutdown>,
    control: &Control,
    started: impl Future<Output = Result<(Connections, Opened), RunError>>,
) -> Result<(), RunError>
where
    Connections: CloseAll,
    Opened: RunRoutes<State>,
    AfterStartup: HookList<State>,
    OnShutdown: HookList<State>,
    AfterShutdown: HookList<State>,
{
    let (connections, opened) = match started.await {
        Ok(started) => started,
        Err(err) => {
            control.fail_app("app", "startup failed");
            return Err(err);
        }
    };
    #[cfg(ruststream_alloc)]
    let state = Arc::new(state());
    #[cfg(not(ruststream_alloc))]
    let state = state();
    control.running();
    let host = AppHost::new();
    let signal = LoopSignal::new(control);
    // The idle flags of the subscriptions live in this future, above the join of the loops that
    // borrow them.
    let parks = <Opened as RunRoutes<State>>::Parks::default();
    let startup = async {
        let outcome = hooks.after_startup.call(&state).await;
        if outcome.is_err() {
            control.fail_app("app", "an after_startup hook failed");
        }
        outcome
    };
    let startup = {
        // The loops are the deepest future of the app, so they lie pinned in this frame and the
        // join below holds a reference to them: a reference nests no type the compiler lays out,
        // so the app's future is as deep as its loops plus this frame. They go when the join
        // ends, before the shutdown hooks run.
        let mut loops = pin!(opened.run_parked(&parks, signal, &state, &host));
        let serve = async {
            // The loops end on the stop, or on their own once every stream has ended.
            if let Either::Right(((), rest)) = select(loops.as_mut(), pin!(signal.watch())).await {
                rest.await;
            }
            // Every loop has ended, so nothing detaches more work: the host finishes what it
            // holds.
            host.close();
        };
        let ((), (), startup) = join3(serve, host.drive(), startup).await;
        startup
    };
    hooks.on_shutdown.call_all(&state, "on_shutdown").await;
    connections.close_all().await;
    hooks
        .after_shutdown
        .call_all(&state, "after_shutdown")
        .await;
    if let Err(source) = startup {
        return Err(RunError::Startup { source });
    }
    if control.has_failed() {
        return Err(RunError::Failed);
    }
    control.stopped();
    Ok(())
}

/// Why an [`EmbeddedApp`] stopped other than on its control's request.
///
/// # Examples
///
/// See [`EmbeddedApp`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RunError {
    /// A broker did not connect.
    #[error("broker `{broker}` did not connect")]
    Connect {
        /// The broker's type.
        broker: &'static str,
        /// The broker's error.
        #[source]
        source: BoxError,
    },
    /// A broker refused a subscription.
    #[error("broker `{broker}` refused a subscription")]
    Subscribe {
        /// The broker's type.
        broker: &'static str,
        /// The broker's error.
        #[source]
        source: BoxError,
    },
    /// An `after_startup` hook failed.
    #[error("an after_startup hook failed")]
    Startup {
        /// The hook's error.
        #[source]
        source: BoxError,
    },
    /// A subscription failed under a fail-fast policy; the log names it and the reason.
    #[error("a subscription failed under a fail-fast policy")]
    Failed,
}
