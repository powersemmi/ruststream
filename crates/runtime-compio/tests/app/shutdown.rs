//! The graceful shutdown: it waits for an in-flight handler and the work it leaves behind, and a
//! handler or a continuation that outlasts `shutdown_timeout` is cancelled at the cap.
//!
//! The subject is the runner's teardown, which the harness does not drive, so these tests call
//! `start`, `run_until` and `shutdown` themselves.

use std::convert::Infallible;
use std::future::{pending, ready};
use std::io;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};

use event_listener::{Event, Listener};
use futures::StreamExt;
use futures::future::select;
use ruststream_memory::local::LocalMemoryBroker;
use ruststream_runtime::{AppInfo, HandlerOutcome, Workers, subscriber};
use ruststream_runtime_compio::{Cores, RustStream, RustStreamError, time, yield_now};

use super::support::{Log, On, on_runtime, wire};

/// Reports to the log when it is dropped, which is how a cancelled handler is seen.
struct Dropped(Log, &'static str);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.add(self.1);
    }
}

/// Runs `run` on a thread with `cores` and gives up on it after fifteen seconds (`None`): a
/// shutdown that hangs is a defect, which the caller's `expect` turns into a failed test.
fn run_guarded(
    cores: Cores,
    run: impl FnOnce(Cores) -> Result<(), RustStreamError> + Send + 'static,
) -> Option<Result<(), RustStreamError>> {
    let (done, finished) = channel();
    thread::spawn(move || {
        let _ = done.send(run(cores));
    });
    finished.recv_timeout(Duration::from_secs(15)).ok()
}

/// A count of the times a point of the scenario was reached, and a wait for the count: how a test
/// of the teardown learns that a handler holds its delivery, which no lifecycle signal reports.
#[derive(Default)]
struct Latch {
    reached: AtomicUsize,
    event: Event,
}

impl Latch {
    /// Counts one more arrival and wakes every waiter.
    fn reach(&self) {
        self.reached.fetch_add(1, Ordering::SeqCst);
        self.event.notify(usize::MAX);
    }

    /// Blocks the thread until the point was reached once, or for `limit`; says which. For a
    /// handler that holds its core.
    fn holds_until_reached(&self, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        loop {
            let listener = self.event.listen();
            if self.reached.load(Ordering::SeqCst) > 0 {
                return true;
            }
            if listener.wait_deadline(deadline).is_none() {
                return false;
            }
        }
    }

    /// Resolves once the point was reached `times` times.
    async fn reached(&self, times: usize) {
        loop {
            if self.reached.load(Ordering::SeqCst) >= times {
                return;
            }
            let listener = self.event.listen();
            // Read again: an arrival between the first read and `listen` notified nobody.
            if self.reached.load(Ordering::SeqCst) >= times {
                return;
            }
            listener.await;
        }
    }
}

#[test]
fn shutdown_waits_for_an_in_flight_handler_and_its_continuation() {
    let log = Log::default();
    let (source, mut line) = wire("orders", &log);
    // The handler holds the delivery until the test lets it go, once the shutdown has begun.
    let release = Arc::new(Latch::default());
    let began = Arc::new(Latch::default());
    let shutting = Arc::new(Latch::default());
    let (gate, handling, shutting_down) = (
        Arc::clone(&release),
        Arc::clone(&began),
        Arc::clone(&shutting),
    );
    // Reached by the hook that runs once the brokers have closed.
    let closed = Arc::new(Latch::default());
    let close_seen = Arc::clone(&closed);

    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_shutdown(async move |_state: Arc<()>| {
            shutting.reach();
            Ok::<_, Infallible>(())
        })
        .after_shutdown({
            let log = log.clone();
            async move |_state: Arc<()>| {
                log.add("after_shutdown");
                closed.reach();
                Ok::<_, Infallible>(())
            }
        })
        .with_broker(LocalMemoryBroker::<8>::new(), {
            let log = log.clone();
            move |b| {
                b.include(
                    subscriber(
                        source,
                        On(move |_| {
                            let (log, gate, began) =
                                (log.clone(), Arc::clone(&gate), Arc::clone(&began));
                            let closed = Arc::clone(&close_seen);
                            async move {
                                log.add("handler start");
                                began.reach();
                                gate.reached(1).await;
                                log.add("handler end");
                                Err(HandlerOutcome::ack().and_after(async move {
                                    // A shutdown that does not wait for this closes the brokers
                                    // well within the limit, and their close ends the wait.
                                    select(
                                        pin!(closed.reached(1)),
                                        time::sleep(Duration::from_secs(1)),
                                    )
                                    .await;
                                    log.add("continuation");
                                }))
                            }
                        }),
                    )
                    .build(),
                )
            }
        });

    on_runtime(async {
        let running = app.start().await.expect("the service starts");
        line.post(1);
        handling.reached(1).await;

        let shutdown = running.shutdown();
        let released = async {
            // The shutdown has begun and the handler still holds the delivery.
            shutting_down.reached(1).await;
            release.reach();
        };
        let (outcome, ()) = futures::join!(shutdown, released);
        outcome.expect("a clean shutdown");
        assert_eq!(line.acked.next().await, Some(1));
    });

    let entries = log.entries();
    let at = |what: &str| {
        entries
            .iter()
            .position(|entry| entry == what)
            .unwrap_or_else(|| panic!("{what:?} is missing from {entries:?}"))
    };
    assert!(at("handler start") < at("handler end"), "{entries:?}");
    assert!(at("handler end") < at("continuation"), "{entries:?}");
    assert!(
        at("continuation") < at("after_shutdown"),
        "the shutdown waited for the continuation: {entries:?}"
    );
}

#[test]
fn a_handler_stuck_past_the_timeout_is_cancelled_at_the_cap() {
    let log = Log::default();
    let (source, line) = wire("orders", &log);
    // The teardown is tested while a handler holds its delivery: the latch says when one does.
    let began = Arc::new(Latch::default());
    let handling = Arc::clone(&began);
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .shutdown_timeout(Duration::from_millis(100))
        .with_broker(LocalMemoryBroker::<8>::new(), {
            let log = log.clone();
            move |b| {
                b.include(
                    subscriber(
                        source,
                        On(move |_| {
                            let (log, began) = (log.clone(), Arc::clone(&began));
                            async move {
                                let _stuck = Dropped(log, "handler dropped");
                                began.reach();
                                pending::<()>().await;
                                Ok(())
                            }
                        }),
                    )
                    .build(),
                )
            }
        });

    on_runtime(async {
        let running = app.start().await.expect("the service starts");
        line.post(1);
        handling.reached(1).await;
        running
            .shutdown()
            .await
            .expect("the cap ends the shutdown cleanly");
    });

    assert!(
        log.entries().contains(&"handler dropped".to_owned()),
        "the stuck handler was cancelled: {:?}",
        log.entries()
    );
}

#[test]
fn the_brokers_close_only_after_a_worker_on_another_core_is_gone() {
    let log = Log::default();
    let (source, line) = wire("orders", &log);
    let poster = line.poster();
    // The teardown is tested while a handler holds its delivery: the latch says when one does.
    let began = Arc::new(Latch::default());
    let handling = Arc::clone(&began);
    let after = log.clone();
    // What the handler on a further core holds it for: the shutdown has begun, and then the
    // brokers had their time to close under it.
    let stopping = Arc::new(Latch::default());
    let closed = Arc::new(Latch::default());
    let held = Arc::new(AtomicBool::new(false));
    let (stop_seen, close_seen, holds) = (
        Arc::clone(&stopping),
        Arc::clone(&closed),
        Arc::clone(&held),
    );
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .shutdown_timeout(Duration::from_millis(20))
        .after_startup(async move |_state: Arc<()>| {
            poster.post(1);
            poster.post(2);
            Ok::<_, Infallible>(())
        })
        .on_shutdown({
            let stopping = Arc::clone(&stopping);
            async move |_state: Arc<()>| {
                stopping.reach();
                Ok::<_, Infallible>(())
            }
        })
        .after_shutdown(async move |_state: Arc<()>| {
            after.add("after_shutdown");
            closed.reach();
            Ok::<_, Infallible>(())
        })
        .with_broker(LocalMemoryBroker::<8>::new(), {
            let log = log.clone();
            move |b| {
                b.include(
                    subscriber(
                        source,
                        On(move |_| {
                            let (log, began) = (log.clone(), Arc::clone(&began));
                            let (stopping, closed, held) = (
                                Arc::clone(&stop_seen),
                                Arc::clone(&close_seen),
                                Arc::clone(&holds),
                            );
                            async move {
                                let _stuck = Dropped(log, "handler dropped");
                                began.reach();
                                // A handler that holds its core past the cap, as a blocking call
                                // does: the cap of that core can only start once it lets go.
                                if thread::current()
                                    .name()
                                    .is_some_and(|name| name.starts_with("ruststream-core"))
                                {
                                    assert!(
                                        stopping.holds_until_reached(Duration::from_secs(10)),
                                        "the shutdown never began while the core was held"
                                    );
                                    held.store(true, Ordering::SeqCst);
                                    // Brokers that do not wait for this worker close well within
                                    // this, and their close ends the hold.
                                    closed.holds_until_reached(Duration::from_secs(1));
                                }
                                pending::<()>().await;
                                Ok(())
                            }
                        }),
                    )
                    .build(),
                )
                .workers(Workers::pool(NonZeroUsize::new(2).expect("two")))
            }
        });

    let cores = Cores::new(NonZeroUsize::new(3).expect("three"))
        .unpinned()
        .without_signals();
    run_guarded(cores, move |cores| {
        app.run_until(cores, async move {
            handling.reached(2).await;
        })
    })
    .expect("the run ended in time")
    .expect("the cap ends the run cleanly");
    assert!(
        held.load(Ordering::SeqCst),
        "no worker held a further core during the shutdown"
    );

    let entries = log.entries();
    let closed = entries.iter().position(|entry| *entry == "after_shutdown");
    let last_dropped = entries
        .iter()
        .rposition(|entry| *entry == "handler dropped");
    assert!(
        closed
            .zip(last_dropped)
            .is_some_and(|(closed, dropped)| dropped < closed),
        "every handler is gone before the brokers close: {entries:?}"
    );
}

#[test]
fn a_worker_stuck_on_another_core_is_cancelled_at_the_cap_and_the_run_ends() {
    let log = Log::default();
    let (source, line) = wire("orders", &log);
    let poster = line.poster();
    // The teardown is tested while a handler holds its delivery: the latch says when one does.
    let began = Arc::new(Latch::default());
    let handling = Arc::clone(&began);
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .shutdown_timeout(Duration::from_millis(100))
        .after_startup(async move |_state: Arc<()>| {
            poster.post(1);
            poster.post(2);
            Ok::<_, Infallible>(())
        })
        .with_broker(LocalMemoryBroker::<8>::new(), {
            let log = log.clone();
            move |b| {
                b.include(
                    subscriber(
                        source,
                        On(move |_| {
                            let (log, began) = (log.clone(), Arc::clone(&began));
                            async move {
                                let _stuck = Dropped(log, "handler dropped");
                                began.reach();
                                pending::<()>().await;
                                Ok(())
                            }
                        }),
                    )
                    .build(),
                )
                .workers(Workers::pool(NonZeroUsize::new(2).expect("two")))
            }
        });

    // Both workers hold a delivery - one runs on core 0, the other on core 1 - before the run ends.
    let cores = Cores::new(NonZeroUsize::new(3).expect("three"))
        .unpinned()
        .without_signals();
    run_guarded(cores, move |cores| {
        app.run_until(cores, async move {
            handling.reached(2).await;
        })
    })
    .expect("the run ended in time")
    .expect("the cap ends the run cleanly");

    let dropped = log
        .entries()
        .iter()
        .filter(|entry| *entry == "handler dropped")
        .count();
    assert_eq!(
        dropped,
        2,
        "both stuck handlers were cancelled: {:?}",
        log.entries()
    );
}

#[test]
fn a_continuation_that_outlasts_the_timeout_is_abandoned_at_the_cap() {
    let log = Log::default();
    let (source, mut line) = wire("orders", &log);
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .shutdown_timeout(Duration::from_millis(100))
        .after_shutdown({
            let log = log.clone();
            async move |_state: Arc<()>| {
                log.add("after_shutdown");
                Ok::<_, Infallible>(())
            }
        })
        .with_broker(LocalMemoryBroker::<8>::new(), {
            let log = log.clone();
            move |b| {
                b.include(
                    subscriber(
                        source,
                        On(move |_| {
                            let log = log.clone();
                            ready(Err(HandlerOutcome::ack().and_after(async move {
                                let _stuck = Dropped(log, "continuation dropped");
                                pending::<()>().await;
                            })))
                        }),
                    )
                    .build(),
                )
            }
        });

    on_runtime(async {
        let running = app.start().await.expect("the service starts");
        line.post(1);
        assert_eq!(line.acked.next().await, Some(1));
        // The continuation is spawned after the settlement; give the core its turn.
        yield_now().await;
        running
            .shutdown()
            .await
            .expect("the cap ends the shutdown cleanly");
    });

    assert!(
        log.entries().contains(&"after_shutdown".to_owned()),
        "the shutdown went on past the continuation: {:?}",
        log.entries()
    );
}

#[test]
fn a_failing_shutdown_hook_does_not_stop_the_shutdown() {
    let log = Log::default();
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_shutdown(async |_state: Arc<()>| Err::<(), _>(io::Error::other("flush failed")))
        .after_shutdown({
            let log = log.clone();
            async move |_state: Arc<()>| {
                log.add("after_shutdown");
                Ok::<_, Infallible>(())
            }
        })
        .register_broker(LocalMemoryBroker::<8>::new());

    on_runtime(async {
        let running = app.start().await.expect("the service starts");
        running
            .shutdown()
            .await
            .expect("a hook that fails is logged, not returned");
    });

    assert_eq!(log.entries(), ["after_shutdown"]);
}
