//! The two other ways to run a compio service: `run_until` a future of the caller's, and `start`
//! on the current compio runtime. Each is a test.
//!
//! ```text
//! cargo test --example compio_running --no-default-features --features compio,testing,macros,memory,json
//! ```

// A compio service runs on the thread that awaits it; its start and stop carry no `Send`.
#![allow(clippy::future_not_send)]

use std::error::Error;
use std::num::NonZeroUsize;
use std::thread;

use futures::channel::oneshot;
use ruststream::diagnostics::TracingLogger;
use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::HandlerOutcome;
use ruststream::runtime::compio::{
    App, AppInfo, Cores, HealthProbe, HealthState, RustStream, RustStreamError,
};
use ruststream::{Outgoing, subscriber};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
}

#[subscriber(LocalMemorySource::new("orders"))]
async fn accept(order: &Order) -> HandlerOutcome {
    tracing::info!(order.id, "accepted");
    HandlerOutcome::ack()
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .logger(TracingLogger)
        .with_broker(LocalMemoryBroker::<4>::new(), |b| b.include(accept))
}

// --8<-- [start:run_until]
const CORES: NonZeroUsize = NonZeroUsize::new(2).unwrap();

fn main() -> Result<(), Box<dyn Error>> {
    let (stop, stopped) = oneshot::channel();
    // The caller's own reason to stop: here a thread that asks at once.
    thread::spawn(move || stop.send(()));
    // `SIGINT` and `SIGTERM` are left to the process.
    let cores = Cores::new(CORES).without_signals();
    app().run_until(cores, async {
        let _ = stopped.await;
    })?;
    Ok(())
}
// --8<-- [end:run_until]

// A plain build only runs `main`; the test starts the service this way.
#[cfg_attr(not(test), allow(dead_code))]
// --8<-- [start:start]
/// Starts the service on the current compio runtime and stops it once `work` is done.
async fn serve(work: impl AsyncFnOnce(HealthProbe)) -> Result<HealthState, RustStreamError> {
    // `start` returns once every subscription is open.
    let running = app().start().await?;
    let health = running.health();
    work(health.clone()).await;
    running.shutdown().await?;
    // The probe outlives the service and reports its final state.
    Ok(health.state())
}
// --8<-- [end:start]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use compio::runtime::Runtime;
    use ruststream::runtime::compio::HealthState;

    use super::{main, serve};

    #[test]
    fn the_run_ends_when_the_callers_future_does() -> Result<(), Box<dyn Error>> {
        main()
    }

    #[test]
    fn a_started_service_reports_its_health() -> Result<(), Box<dyn Error>> {
        Runtime::new()?.block_on(async {
            let mut seen = None;
            let after = serve(async |health| seen = Some(health.state())).await?;
            assert_eq!(seen, Some(HealthState::Running));
            assert_eq!(after, HealthState::Stopped);
            Ok(())
        })
    }
}
