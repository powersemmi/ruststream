//! What `.error` is told when a copy, a dead letter or a broker-moved retry fails, and what is
//! only logged.

use super::{Alert, DownPublish, Job, Lost, ManagedQueue, RETRY_DELAY, RefuseNamed, cause};

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use ruststream::Bytes;
use ruststream::memory::prelude::*;
use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream::testing::TestApp;

use crate::copied_queue::Queue;
use crate::log_capture;

/// Asks for a retry later, and records what it learns if the copy is lost.
#[subscriber(Queue { name: "jobs" })]
async fn on_job(job: &Job, State(alerts): State<Arc<Mutex<Vec<Alert>>>>) -> HandlerOutcome {
    let _ = job.id;
    HandlerOutcome::retry_after(RETRY_DELAY).error(async move |failures: Failures| {
        for failed in failures {
            let (err, lost) = failed.into_parts();
            let alert = Alert {
                destination: lost.destination().to_owned(),
                error: cause(&*err),
                bytes: lost.payload().map_or(0, Bytes::len),
            };
            alerts.lock().expect("alerts").push(alert);
        }
    })
}

/// The dead-letter copy a retry becomes at the mount's cap is a publish the runtime makes for the
/// outcome: when it fails, the handler's `.error` is told.
#[tokio::test(start_paused = true)]
async fn a_failed_dead_letter_copy_reaches_the_error_continuation() {
    let lost = Lost::default();
    let startup = lost.clone();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .publish_layer(RefuseNamed(&["jobs.dead"]))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(on_job)
                .max_attempts(nonzero!(2u32))
                .dead_letter("jobs.dead")
                .out_retry(Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 3 })
        .to("jobs")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    // The first retry is a copy to the subscription; the second delivery is at the cap, so its
    // retry goes to the dead letter, which the broker refuses.
    tb.broker::<MemoryBroker>()
        .subscriber("jobs")
        .assert_called(2);
    assert_eq!(
        *lost.alerts.lock().expect("alerts"),
        [Alert {
            destination: "jobs.dead".to_owned(),
            error: "broker down".to_owned(),
            bytes: br#"{"id":3}"#.len(),
        }],
    );
}

/// What a one-shot `.error` owns: not `Clone`, so only a closure that is called once accepts it.
struct Ticket(Lost);

/// The `.error` of a single outcome is a one-shot closure: it may own a value that cannot be
/// cloned, and it runs once for the one copy that fails.
#[tokio::test(start_paused = true)]
async fn a_single_outcome_error_owns_a_capture_that_is_not_clone() {
    #[subscriber(Queue { name: "ticketed" })]
    async fn ticketed(job: &Job, ctx: &mut Context<'_, (), Lost>) -> HandlerOutcome {
        let ticket = Ticket(ctx.state().clone());
        let id = job.id;
        HandlerOutcome::retry_after(RETRY_DELAY).error(async move |failures: Failures| {
            // Consuming the whole ticket makes the closure own it, so the closure is not `Clone`.
            let ticket = ticket;
            for failed in failures {
                let (err, lost) = failed.into_parts();
                // Consuming the whole ticket makes the closure own it, so the closure is not `Clone`.
                let lost_log = ticket.0.clone();
                lost_log.alerts.lock().expect("alerts").push(Alert {
                    destination: lost.destination().to_owned(),
                    error: format!("{id} {err}"),
                    bytes: lost.payload().map_or(0, Bytes::len),
                });
            }
        })
    }

    let lost = Lost::default();
    let startup = lost.clone();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .publish_layer(RefuseNamed(&["ticketed"]))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(ticketed).out_retry(Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 7 })
        .to("ticketed")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    assert_eq!(lost.alerts.lock().expect("alerts").len(), 1);
}

/// A single delivery's `Failures` holds one `Failed`, with the error and the message the runtime
/// tried to send: its bytes and the headers it carried, the retry count among them. The delivery
/// is not run again.
#[tokio::test(start_paused = true)]
async fn a_single_delivery_hands_one_failed_with_its_bytes_and_headers() {
    #[subscriber(Queue { name: "single" })]
    async fn single(job: &Job, ctx: &mut Context<'_, (), Lost>) -> HandlerOutcome {
        let lost = ctx.state().clone();
        let id = job.id;
        HandlerOutcome::retry_after(RETRY_DELAY).error(async move |failures: Failures| {
            assert_eq!(failures.len(), 1);
            for failed in failures {
                let retries = failed
                    .message()
                    .headers()
                    .get_str(RETRY_COUNT_HEADER)
                    .unwrap_or("none")
                    .to_owned();
                lost.alerts.lock().expect("alerts").push(Alert {
                    destination: failed.message().destination().to_owned(),
                    error: format!("{id} {} retries {retries}", failed.error()),
                    bytes: failed.message().payload().map_or(0, Bytes::len),
                });
            }
        })
    }

    let lost = Lost::default();
    let startup = lost.clone();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(startup))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(single).out_retry(DownPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 8 })
        .to("single")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    tb.broker::<MemoryBroker>()
        .subscriber("single")
        .assert_called_once();
    assert_eq!(
        *lost.alerts.lock().expect("alerts"),
        [Alert {
            destination: "single".to_owned(),
            error: "8 broker down retries 1".to_owned(),
            bytes: br#"{"id":8}"#.len(),
        }],
    );
}

/// Republishes the very message that failed through another `Out`: the same bytes reach another
/// destination, with no decoding in between.
#[subscriber(Queue { name: "forwarding" })]
async fn forwarding(job: &Job, Out(dead): Out<impl Publisher>) -> HandlerOutcome {
    let _ = job.id;
    let dead = dead.clone();
    HandlerOutcome::retry_after(RETRY_DELAY).error(async move |failures: Failures| {
        for failed in failures {
            let message = failed.into_message();
            dead.message(&message)
                .to("dead")
                .with_headers(message.headers().clone())
                .publish()
                .await
                .expect("forwarded");
        }
    })
}

#[tokio::test(start_paused = true)]
async fn a_failed_message_is_republished_through_another_out_as_it_was() {
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .publish_layer(RefuseNamed(&["forwarding"]))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(forwarding)
                .out(DefaultSlot, Publish)
                .out_retry(Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 9 })
        .to("forwarding")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    tb.broker::<MemoryBroker>()
        .published::<Job>("dead")
        .assert_called_once()
        .with(&Job { id: 9 });
}

/// A copy the broker refuses, with no `.error` to tell, is logged with the subscription, the
/// destination, the message type and the error, and is lost: the handler does not run again.
#[tokio::test(start_paused = true)]
async fn a_failed_copy_without_a_continuation_is_logged_and_lost() {
    #[subscriber(Queue { name: "unwatched" })]
    async fn unwatched(job: &Job) -> HandlerOutcome {
        let _ = job.id;
        HandlerOutcome::retry_after(RETRY_DELAY)
    }

    let captured = log_capture::Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(unwatched).out_retry(DownPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 5 })
        .to("unwatched")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    tb.broker::<MemoryBroker>()
        .subscriber("unwatched")
        .assert_called_once();
    let lines = captured.lines_with("publishing the message failed and is not repeated; the message is lost unless the broker took it");
    assert_eq!(lines.len(), 1, "{lines:?}");
    for needle in [
        "subscription=unwatched",
        "destination=unwatched",
        "error=broker down",
        "Job",
    ] {
        assert!(lines[0].contains(needle), "{needle}: {}", lines[0]);
    }
}

/// Asks for a retry later, with an `.error` the runtime can never run on this subscription.
#[subscriber(ManagedQueue { name: "managed" })]
async fn managed_job(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    HandlerOutcome::retry_after(RETRY_DELAY).error(async move |failures: Failures| {
        for failed in failures {
            let (_err, _lost) = failed.into_parts();
        }
    })
}

/// Returns an outcome with no `.error`.
#[subscriber(ManagedQueue { name: "managed" })]
async fn managed_plain_job(job: &Job) -> HandlerOutcome {
    let _ = job.id;
    HandlerOutcome::retry_after(RETRY_DELAY)
}

/// Each outcome that carries an `.error` on a subscription whose broker moves the deliveries
/// warns, naming the subscription; the compile and the startup stay quiet.
#[tokio::test(start_paused = true)]
async fn an_error_continuation_on_a_broker_moved_subscription_warns_each_time() {
    let captured = log_capture::Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(managed_job));
    let tb = TestApp::start(app).await.expect("harness start");
    let marker = "the outcome carries an `.error` continuation";
    assert!(captured.lines_with(marker).is_empty(), "nothing at startup");

    for id in [1, 2] {
        tb.broker::<MemoryBroker>()
            .message(&Job { id })
            .to("managed")
            .publish()
            .await
            .expect("publish");
    }
    tb.settle().await.expect("settle");

    let lines = captured.lines_with(marker);
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("subscription=managed"), "{}", lines[0]);
}

/// An outcome with no `.error` on such a subscription costs no warning.
#[tokio::test(start_paused = true)]
async fn an_outcome_without_an_error_continuation_on_a_broker_moved_subscription_is_quiet() {
    let captured = log_capture::Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("errors", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(managed_plain_job));
    let tb = TestApp::start(app).await.expect("harness start");
    tb.broker::<MemoryBroker>()
        .message(&Job { id: 1 })
        .to("managed")
        .publish()
        .await
        .expect("publish");
    tb.settle().await.expect("settle");

    assert_eq!(
        captured.lines_with("the outcome carries an `.error` continuation"),
        Vec::<String>::new()
    );
}

/// Asks for a retry later, and sends the alert through its own `Out` publisher if the copy is lost.
#[subscriber(Queue { name: "outs" })]
async fn on_job_out(job: &Job, Out(alerts): Out<impl Publisher>) -> HandlerOutcome {
    let id = job.id;
    let alerts = alerts.clone();
    HandlerOutcome::retry_after(RETRY_DELAY).error(async move |failures: Failures| {
        for failed in failures {
            let (err, lost) = failed.into_parts();
            let alert = Alert {
                destination: lost.destination().to_owned(),
                error: err.to_string(),
                bytes: usize::try_from(id).expect("small id"),
            };
            alerts
                .message(&alert)
                .to("alerts")
                .publish()
                .await
                .expect("alert published");
        }
    })
}

/// The `.error` closure publishes through a cloned `Out` publisher it captured.
#[tokio::test(start_paused = true)]
async fn the_error_continuation_publishes_through_a_captured_out_publisher() {
    let app =
        RustStream::new(AppInfo::new("errors", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(on_job_out)
                .out(DefaultSlot, Publish)
                .out_retry(DownPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Job { id: 7 })
        .to("outs")
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("advance");

    tb.broker::<MemoryBroker>()
        .published::<Alert>("alerts")
        .assert_called_once()
        .with(&Alert {
            destination: "outs".to_owned(),
            error: "broker down".to_owned(),
            bytes: 7,
        });
}
