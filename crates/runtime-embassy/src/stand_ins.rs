//! The test harness's stand-ins: subscriptions a test mounts on the app's brokers, opened ahead of
//! the app's own and run beside them.
//!
//! The app is one future with everything in its type, while the closure that asks for a stand-in
//! cannot grow that type, so the stand-ins are boxed. They are the harness's own work: their
//! opening, every poll of their loops and their drop run inside [`harness_section`].

use alloc::boxed::Box;
use alloc::rc::Rc;
#[cfg(ruststream_alloc)]
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::any::{TypeId, type_name};
use core::cell::Cell;
use core::fmt;
use core::future::poll_fn;
use core::marker::PhantomData;
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll};

use futures::future::join;
use ruststream_core::Broker;
use ruststream_runtime::testing::{InProcess, InProcessRun, harness_section};
use ruststream_runtime::{BoxError, Detach, Halt, OpenRoutes, RunRoutes, ShutdownWait};

use crate::app::RunError;
use crate::control::{Control, LoopSignal};
use crate::host::AppHost;
use crate::in_process::StartInProcess;

/// The app's state as a route list lends it to its loops.
#[cfg(ruststream_alloc)]
type StateRef<'a, State> = &'a Arc<State>;
/// The app's state as a route list lends it to its loops.
#[cfg(not(ruststream_alloc))]
type StateRef<'a, State> = &'a State;

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Why a stand-in did not open: the broker's type and its error.
type Refused = (&'static str, BoxError);

/// The broker a stand-in names that the app does not register exactly once: its type name and
/// how many of it the app has.
#[doc(hidden)]
pub type StandInRefusal = Rc<Cell<Option<(&'static str, usize)>>>;

/// A stand-in whose routes are not open yet.
trait Unopened<State> {
    fn open<'a>(
        self: Box<Self>,
        run: &'a InProcessRun,
    ) -> Boxed<'a, Result<Box<dyn Opened<State>>, Refused>>
    where
        State: 'a;
}

/// A stand-in's opened routes.
trait Opened<State> {
    fn run<'a>(
        self: Box<Self>,
        signal: LoopSignal<'a>,
        state: StateRef<'a, State>,
        host: &'a AppHost,
    ) -> Boxed<'a, ()>
    where
        Self: 'a;
}

impl<State, Routes> Opened<State> for Routes
where
    Routes: RunRoutes<State>,
{
    fn run<'a>(
        self: Box<Self>,
        signal: LoopSignal<'a>,
        state: StateRef<'a, State>,
        host: &'a AppHost,
    ) -> Boxed<'a, ()>
    where
        Self: 'a,
    {
        Box::pin(RunRoutes::run(*self, signal, state, host))
    }
}

/// The routes of one stand-in, on the app's broker of type `B`.
struct Stand<B, Routes> {
    routes: Routes,
    broker: PhantomData<fn() -> B>,
}

impl<State, B, Routes> Unopened<State> for Stand<B, Routes>
where
    B: InProcess + 'static,
    Routes: OpenRoutes<B, State, Opened: 'static> + 'static,
{
    fn open<'a>(
        self: Box<Self>,
        run: &'a InProcessRun,
    ) -> Boxed<'a, Result<Box<dyn Opened<State>>, Refused>>
    where
        State: 'a,
    {
        Box::pin(async move {
            // The list is checked against the app's brokers before any of them connects, and
            // every one of them is connected by now.
            let (connected, scope) = {
                let brokers = run.brokers();
                let broker = brokers
                    .iter()
                    .find(|broker| broker.is::<B>())
                    .expect("the app has one broker of the stand-in's type");
                (broker.connected(), run.scope(broker.scope_id()))
            };
            // The count is let go with this block: the shutdown takes the connection back.
            let connected = connected
                .and_then(|connected| connected.downcast::<<B as Broker>::Connected>().ok())
                .expect("the app holds the connected form of the broker's own type");
            let opened = self
                .routes
                .open(&connected, &scope)
                .await
                .map_err(|source| (type_name::<B>(), source))?;
            let opened: Box<dyn Opened<State>> = Box::new(opened);
            Ok(opened)
        })
    }
}

/// The stand-ins a test asks for, not yet open.
#[doc(hidden)]
pub struct StandInList<State> {
    named: Vec<(TypeId, &'static str)>,
    stand_ins: Vec<Box<dyn Unopened<State>>>,
    refusal: StandInRefusal,
}

impl<State> Default for StandInList<State> {
    fn default() -> Self {
        Self {
            named: Vec::new(),
            stand_ins: Vec::new(),
            refusal: StandInRefusal::default(),
        }
    }
}

impl<State> fmt::Debug for StandInList<State> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StandInList")
            .field("stand_ins", &self.stand_ins.len())
            .finish_non_exhaustive()
    }
}

impl<State> Drop for StandInList<State> {
    // The list is dropped inside the app's run, where the harness's own memory is let through.
    fn drop(&mut self) {
        harness_section(|| {
            drop(mem::take(&mut self.named));
            drop(mem::take(&mut self.stand_ins));
        });
    }
}

impl<State> StandInList<State> {
    /// Notes that the test names the broker of type `B`, which the app must register exactly once.
    pub fn name<B: 'static>(&mut self) {
        self.named.push((TypeId::of::<B>(), type_name::<B>()));
    }

    /// Adds the routes of a stand-in on the broker of type `B`, which [`name`](Self::name) noted.
    pub fn push<B, Routes>(&mut self, routes: Routes)
    where
        B: InProcess + 'static,
        Routes: OpenRoutes<B, State, Opened: 'static> + 'static,
    {
        self.stand_ins.push(Box::new(Stand {
            routes,
            broker: PhantomData::<fn() -> B>,
        }));
    }

    /// Where the run leaves the first broker it refuses.
    #[must_use]
    pub fn refusal(&self) -> StandInRefusal {
        Rc::clone(&self.refusal)
    }

    /// Refuses a named broker the app's `tree` does not hold exactly once.
    pub(crate) fn check<Tree: StartInProcess<State>>(&self, tree: &Tree) -> Result<(), RunError> {
        for &(broker, name) in &self.named {
            let count = tree.count_brokers(broker);
            if count != 1 {
                self.refusal.set(Some((name, count)));
                return Err(RunError::Failed);
            }
        }
        Ok(())
    }

    /// Opens every stand-in, first asked for first.
    pub(crate) async fn open<'c>(
        mut self,
        run: &InProcessRun,
        control: &'c Control,
    ) -> Result<OpenedStandIns<'c, State>, RunError> {
        let asked = mem::take(&mut self.stand_ins);
        InHarness::new(async move || {
            let mut opened = OpenedStandIns {
                control,
                stand_ins: Vec::with_capacity(asked.len()),
            };
            for stand_in in asked {
                let stand_in = stand_in
                    .open(run)
                    .await
                    .map_err(|(broker, source)| RunError::Subscribe { broker, source })?;
                opened.stand_ins.push(stand_in);
            }
            Ok(opened)
        })
        .await
    }
}

/// The opened stand-ins, one more element of the app's route list. Their loops run on the app's
/// control and on a host of their own, so they ask nothing of the list's signal and host.
pub(crate) struct OpenedStandIns<'c, State> {
    control: &'c Control,
    stand_ins: Vec<Box<dyn Opened<State>>>,
}

impl<State> Drop for OpenedStandIns<'_, State> {
    fn drop(&mut self) {
        harness_section(|| drop(mem::take(&mut self.stand_ins)));
    }
}

impl<State> RunRoutes<State> for OpenedStandIns<'_, State> {
    type Parks = ();

    fn run_parked<Signal, Host>(
        mut self,
        _parks: &(),
        _signal: Signal,
        state: StateRef<'_, State>,
        _host: &Host,
    ) -> impl Future<Output = ()>
    where
        Signal: ShutdownWait + Halt + Clone,
        Host: Detach,
    {
        InHarness::new(async move || {
            let signal = LoopSignal::new(self.control);
            let host = AppHost::new();
            let stand_ins = mem::take(&mut self.stand_ins);
            let mut loops: Vec<_> = stand_ins
                .into_iter()
                .map(|stand_in| stand_in.run(signal, state, &host))
                .collect();
            let ran = async {
                poll_fn(|cx| {
                    loops.retain_mut(|run| run.as_mut().poll(cx).is_pending());
                    if loops.is_empty() {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                host.close();
            };
            join(ran, host.drive()).await;
        })
    }
}

/// A future of the harness's own: made, polled and dropped inside [`harness_section`].
struct InHarness<F>(Option<Pin<Box<F>>>);

impl<F: Future> InHarness<F> {
    fn new(make: impl FnOnce() -> F) -> Self {
        Self(harness_section(|| Some(Box::pin(make()))))
    }
}

impl<F: Future> Future for InHarness<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let future = self.0.as_mut().expect("held until the drop");
        harness_section(|| future.as_mut().poll(cx))
    }
}

impl<F> Drop for InHarness<F> {
    fn drop(&mut self) {
        harness_section(|| self.0 = None);
    }
}
