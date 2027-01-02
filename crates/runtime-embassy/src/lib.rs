//! The embedded runner of RustStream: a device service's app on embassy's executor and clock,
//! on `no_std`.
//!
//! The app is one future that one embassy task awaits. Its type carries every broker, mount,
//! state and hook, so nothing is boxed or erased, and a delivery allocates nothing. With the
//! framework's `alloc` feature the delivery's headers, payloads and continuations live on the
//! heap; without it they live in storage of a fixed size, and the build allocates nothing at
//! startup either. A subscription
//! whose stream is always ready, a handler that retries at once, yields to the executor after
//! every 128 deliveries, so the other tasks of the executor keep running.
//!
//! - [`EmbeddedApp`]: the app builder: `with_broker(broker, |b| chain)`, `with_state`, the
//!   lifecycle hooks, and [`run`](EmbeddedApp::run). [`Mounts`] is the bound a function that
//!   builds the app returns (`EmbeddedApp<impl Mounts>`); [`RunError`] says why a run ended
//!   other than on request.
//! - [`MountSteps`]: the runner's mount steps with counts fixed in the registration's type:
//!   `.pool::<N>()`, `.keyed::<N>()`, `.retry_capacity::<CAP>()` and `.refusal_capacity::<N>()`.
//!   [`Scope`] is the local
//!   router a broker's scope starts from; [`MountChain`] finishes what the scope returns.
//! - [`Control`] and [`Health`]: the stop device code asks for and the health it reads, both in
//!   a `static`.
//! - [`EmbassyClock`]: the runner's clock over embassy-time.
//! - [`frames`]: a broker stand-in over an embassy-sync channel, for the runner's host tests.
//!
//! How a device service is built is taught on the site's
//! [embedded runtime page](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/), and beside it:
//! [running the app](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/application/running/),
//! [testing it](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/application/testing/),
//! [a build without a heap](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/without-a-heap/),
//! [capacities](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/capacities/),
//! [workers](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/subscribers/dispatch/workers/),
//! [batches](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/subscribers/batches/),
//! [retries](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/subscribers/messages/retry-after/) and
//! [the local bus](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/memory/local/).
//!

// The embedded runner runs on one thread; its futures are never sent.
#![allow(clippy::future_not_send)]
#![no_std]

// The unit tests may allocate in a build without the framework's `alloc` feature: the claim of
// that variant is about the framework's own code, which names `alloc` only behind the feature.
#[cfg(any(ruststream_alloc, feature = "testing", test))]
extern crate alloc;

mod app;
mod batch_plan;
mod bindable;
mod clock;
mod control;
mod copies;
mod flag;
pub mod frames;
mod hooks;
mod host;
#[cfg(feature = "testing")]
mod in_process;
mod mailbox;
mod mounts;
#[cfg(feature = "testing")]
mod stand_ins;
mod workers;

#[doc(hidden)]
pub use app::AppBrokers;
pub use app::{EmbeddedApp, Mounts, Parts, RunError, Scope};
#[doc(hidden)]
pub use batch_plan::{Enough, Holds};
#[cfg(not(ruststream_alloc))]
pub use bindable::BindCell;
pub use bindable::{Bindable, Bound};
pub use clock::EmbassyClock;
pub use control::{Control, Health, Stopping};
#[doc(hidden)]
#[doc(hidden)]
pub use hooks::{HookList, Hooks, NoHooks};
#[cfg(feature = "testing")]
#[doc(hidden)]
pub use in_process::StartInProcess;
#[doc(hidden)]
#[cfg(ruststream_alloc)]
pub use mounts::Held;
#[cfg(not(ruststream_alloc))]
#[doc(hidden)]
pub use mounts::Own;
pub use mounts::Registration;
#[doc(hidden)]
pub use mounts::{BrokerMount, CloseAll, ConnectSlot, NoSlot, SharedConnection, StartMounts};
pub use ruststream_runtime::MountChain;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub use stand_ins::{StandInList, StandInRefusal};
pub use workers::MountSteps;
#[doc(hidden)]
pub use workers::{
    DEFAULT_ENCODE_CAPACITY, EmbeddedPlan, Encode, EncodeSize, Keyed, NoRoom, OneWorker, Pool,
    Room, SoFar, WorkerSet,
};
