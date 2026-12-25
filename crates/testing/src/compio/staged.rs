//! The host of the stand-ins on the compio runner: the app's brokers, taken before it starts.

use ruststream_core::SendBroker;
use ruststream_runtime::{BrokerLifecycle, RouterDef};
use ruststream_runtime_compio::StandInParts;

use crate::stand_ins::{Mounts, Registry};

/// What the stand-ins of a test are mounted on.
#[doc(hidden)]
#[allow(missing_debug_implementations)]
pub struct Staged<State>(pub(super) StandInParts<State>);

impl<State> Registry for Staged<State>
where
    State: Send + Sync + 'static,
{
    fn brokers(&self) -> impl Iterator<Item = (Option<&str>, &dyn BrokerLifecycle)> {
        self.0.brokers()
    }
}

impl<B, State, Routes> Mounts<B, State, Routes> for Staged<State>
where
    B: SendBroker + 'static,
    State: Send + Sync + 'static,
    Routes: RouterDef<B, State>,
{
    fn mount(&mut self, position: usize, routes: Routes) {
        self.0.mount_stand_in::<B, Routes>(position, routes);
    }
}
