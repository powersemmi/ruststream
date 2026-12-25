//! The app's brokers connected in process, for the test harness: each broker through its
//! in-process transition, its routes opened under the scope the harness records them in.

// Written over the contract traits, as the production start is.
#![allow(clippy::future_not_send)]

use alloc::rc::Rc;
use core::any::{TypeId, type_name};
use core::future::ready;

use ruststream_runtime::testing::{InProcess, InProcessRun};
use ruststream_runtime::{OpenRoutes, RunRoutes};

use crate::app::RunError;
use crate::control::Control;
use crate::mounts::{BrokerMount, CloseAll, ConnectSlot, Linked, OpenLinked, SharedConnection};
use crate::stand_ins::{OpenedStandIns, StandInList};

/// The app's brokers, started in process: every broker connected through its in-process
/// transition and noted in the harness's run, then every route opened under its broker's scope,
/// so a [`Bound`](crate::Bound) token pairs against a broker registered after its publisher.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "a broker of the embedded app has no in-process mode",
    note = "the test harness connects every broker of the app in process: each implements \
            `InProcess` under its crate's `testing` feature"
)]
pub trait StartInProcess<State>: Sized {
    /// The connected brokers, shut down at the end.
    type Connections: CloseAll;
    /// The opened routes of every broker, run joined.
    type Opened: RunRoutes<State>;
    /// The brokers connected, their routes not yet open.
    type Linked: OpenLinked<State, Connections = Self::Connections, Opened = Self::Opened>;

    /// Connects every broker in process, first registered first. A failure shuts down the
    /// brokers already connected.
    fn connect_in_process(
        self,
        run: &InProcessRun,
    ) -> impl Future<Output = Result<Self::Linked, RunError>>;

    /// How many brokers of the type `broker` the app registers.
    fn count_brokers(&self, broker: TypeId) -> usize;
}

/// Connects every broker of `tree` in process, opens the harness's stand-ins, then every route of
/// the app, so a stand-in is there for the first message the app sends.
pub(crate) async fn start_with_stand_ins<'c, State, Tree>(
    tree: Tree,
    run: &InProcessRun,
    stand_ins: StandInList<State>,
    control: &'c Control,
) -> Result<(Tree::Connections, (OpenedStandIns<'c, State>, Tree::Opened)), RunError>
where
    Tree: StartInProcess<State>,
{
    stand_ins.check(&tree)?;
    let linked = tree.connect_in_process(run).await?;
    let stand_ins = match stand_ins.open(run, control).await {
        Ok(stand_ins) => stand_ins,
        Err(err) => {
            linked.connections().close_all().await;
            return Err(err);
        }
    };
    let (connections, opened) = linked.open().await;
    match opened {
        Ok(opened) => Ok((connections, (stand_ins, opened))),
        Err(err) => {
            drop(stand_ins);
            // The broker connected last closes first.
            connections.close_all().await;
            Err(err)
        }
    }
}

impl<State> StartInProcess<State> for () {
    type Connections = ();
    type Opened = ();
    type Linked = ();

    fn connect_in_process(self, _run: &InProcessRun) -> impl Future<Output = Result<(), RunError>> {
        ready(Ok(()))
    }

    fn count_brokers(&self, _broker: TypeId) -> usize {
        0
    }
}

impl<State, B, Routes, Slot> StartInProcess<State> for BrokerMount<B, Routes, Slot>
where
    B: InProcess + 'static,
    Routes: OpenRoutes<B, State>,
    Slot: ConnectSlot<B>,
{
    type Connections = SharedConnection<B, Slot>;
    type Opened = Routes::Opened;
    type Linked = Linked<B, Routes, Slot>;

    fn count_brokers(&self, broker: TypeId) -> usize {
        usize::from(TypeId::of::<B>() == broker)
    }

    async fn connect_in_process(self, run: &InProcessRun) -> Result<Self::Linked, RunError> {
        let Self {
            broker,
            routes,
            slot,
        } = self;
        let connected = broker
            .connect_in_process()
            .await
            .map_err(|err| RunError::Connect {
                broker: type_name::<B>(),
                source: err.into(),
            })?;
        // The harness reaches the connected form through a count of its own. Its bookkeeping is
        // the harness's, not the framework's, so a build without `alloc` lets it allocate.
        let (connected, scope) = harness_section(|| {
            let connected = Rc::new(connected);
            let scope = run.connected::<B>(&connected);
            (connected, scope)
        });
        #[cfg(ruststream_alloc)]
        let connected = {
            slot.fill(&connected);
            connected
        };
        #[cfg(not(ruststream_alloc))]
        let connected = slot.hold_shared(connected);
        Ok(Linked {
            connection: SharedConnection { connected, slot },
            routes,
            scope,
        })
    }
}

// As the production start: the right side holds the brokers registered first.
impl<State, Later, Earlier> StartInProcess<State> for (Later, Earlier)
where
    Later: StartInProcess<State>,
    Earlier: StartInProcess<State>,
{
    type Connections = (Later::Connections, Earlier::Connections);
    type Opened = (Later::Opened, Earlier::Opened);
    type Linked = (Later::Linked, Earlier::Linked);

    fn count_brokers(&self, broker: TypeId) -> usize {
        self.0.count_brokers(broker) + self.1.count_brokers(broker)
    }

    async fn connect_in_process(self, run: &InProcessRun) -> Result<Self::Linked, RunError> {
        let (later, earlier) = self;
        let earlier = earlier.connect_in_process(run).await?;
        match later.connect_in_process(run).await {
            Ok(later) => Ok((later, earlier)),
            Err(err) => {
                OpenLinked::<State>::connections(earlier).close_all().await;
                Err(err)
            }
        }
    }
}

/// Runs the harness's own bookkeeping: the failing allocator of a build without `alloc` lets an
/// allocation made here through, so what fails is still an allocation of the framework.
#[cfg(not(ruststream_alloc))]
fn harness_section<T>(section: impl FnOnce() -> T) -> T {
    assert_no_alloc::permit_alloc(section)
}

/// Runs the harness's own bookkeeping; a build with `alloc` has no failing allocator.
#[cfg(ruststream_alloc)]
fn harness_section<T>(section: impl FnOnce() -> T) -> T {
    section()
}
