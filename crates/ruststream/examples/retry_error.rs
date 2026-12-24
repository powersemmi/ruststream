//! A dead-letter copy, a batch element's retry copy or a reply that does not go out: the handler's
//! `.error` continuation learns of it, tells a transient cause from a permanent one, and records
//! what was lost. A publish layer stands for a broker that is down. Each scenario is a test.
//!
//! ```text
//! cargo test --example retry_error --features testing,macros,memory,json
//! ```

// A plain build compiles the services; the tests that use them exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::error::Error;
use std::future::ready;
use std::io;

use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "payments")]
struct Payment {
    id: u64,
}

/// What the alert subject receives.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "alerts")]
struct Alert {
    destination: String,
    cause: String,
    /// Whether the broker could take the message later.
    transient: bool,
}

/// A broker that is down, as the app sees it: the layer refuses every publish of the handlers.
#[derive(Clone)]
struct BrokerDown;

impl PublishLayer for BrokerDown {
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        _out: &'a mut Outgoing<'_>,
        _next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> {
        // `next` is never called, so the message does not go out.
        let refused = io::Error::new(io::ErrorKind::ConnectionRefused, "broker down");
        ready(Err(refused.into()))
    }
}

mod error_continuation {
    use std::convert::Infallible;
    use std::error::Error;
    use std::io;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use ruststream::memory::prelude::*;
    use ruststream::runtime::PipelinePublishError;
    use ruststream::testing::TestApp;

    use super::{Alert, BrokerDown, Payment};

    /// The alerts the handler raised, kept where the test reads them.
    type Alerts = Arc<Mutex<Vec<Alert>>>;

    // --8<-- [start:error]
    const RECHECK: Duration = Duration::from_secs(5);

    #[subscriber("payments")]
    async fn reconcile(payment: &Payment, ctx: &mut Context<'_, (), Alerts>) -> HandlerOutcome {
        let id = payment.id;
        let alerts = Arc::clone(ctx.state());
        HandlerOutcome::retry_after(RECHECK).error(async move |failures: Failures| {
            for failed in failures {
                let error = failed.error();
                // The publish layers of the app wrap the cause of a copy that passed through them.
                let cause = error
                    .downcast_ref::<PipelinePublishError>()
                    .and_then(Error::source)
                    .unwrap_or(error);
                // A refused connection may pass later, anything else will not.
                let transient = cause
                    .downcast_ref::<io::Error>()
                    .is_some_and(|err| err.kind() == io::ErrorKind::ConnectionRefused);
                // The dead-letter copy never left: record where it was going and why.
                let destination = failed.message().destination();
                tracing::error!(id, %cause, destination, "dead letter lost");
                alerts.lock().expect("alerts").push(Alert {
                    destination: destination.to_owned(),
                    cause: cause.to_string(),
                    transient,
                });
            }
        })
    }
    // --8<-- [end:error]

    fn app(alerts: &Alerts) -> impl App<State = Alerts> {
        let alerts = Arc::clone(alerts);
        RustStream::new(AppInfo::new("payments", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(alerts))
            .publish_layer(BrokerDown)
            .with_broker(MemoryBroker::new(), |b| {
                // The first attempt is the cap, so this retry becomes a dead letter.
                b.include(reconcile)
                    .max_attempts(nonzero!(1u32))
                    .dead_letter("payments.dead")
                    .out_retry(Publish)
            })
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_dead_letter_reaches_the_handler() -> Result<(), Box<dyn Error>> {
        let alerts = Alerts::default();
        let tb = TestApp::start(app(&alerts)).await?;

        tb.message(&Payment { id: 7 }).publish().await?;
        tb.settle().await?;

        assert_eq!(
            *alerts.lock().expect("alerts"),
            [Alert {
                destination: "payments.dead".to_owned(),
                cause: "broker down".to_owned(),
                transient: true,
            }]
        );
        tb.broker::<MemoryBroker>()
            .subscriber("payments")
            .assert_called_once();
        Ok(())
    }
}

mod reply_error {
    use std::convert::Infallible;
    use std::error::Error;
    use std::sync::{Arc, Mutex};

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;
    use serde::{Deserialize, Serialize};

    use super::BrokerDown;

    /// What the handler recorded about the quotes it could not send.
    type Notes = Arc<Mutex<Vec<String>>>;

    #[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
    #[outgoing(name = "prices")]
    struct PriceRequest {
        id: u64,
    }

    #[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
    #[outgoing(name = "quotes")]
    struct Quote {
        id: u64,
    }

    // --8<-- [start:reply]
    #[subscriber("prices", reply)]
    async fn quote(req: &PriceRequest, ctx: &mut Context<'_, (), Notes>) -> Quote {
        let id = req.id;
        let notes = Arc::clone(ctx.state());
        ctx.after(HandlerOutcome::ack())
            .error(async move |failures: Failures| {
                for failed in failures {
                    tracing::warn!(id, error = %failed.error(), "the quote was not sent");
                    notes
                        .lock()
                        .expect("notes")
                        .push(format!("{id}: {}", failed.error()));
                }
            });
        Quote { id }
    }
    // --8<-- [end:reply]

    fn app(notes: &Notes) -> impl App<State = Notes> {
        let notes = Arc::clone(notes);
        RustStream::new(AppInfo::new("prices", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(notes))
            .publish_layer(BrokerDown)
            .with_broker(MemoryBroker::new(), |b| b.include(quote).out_reply(Publish))
    }

    #[tokio::test]
    async fn a_lost_quote_reaches_the_handler() -> Result<(), Box<dyn Error>> {
        let notes = Notes::default();
        let tb = TestApp::start(app(&notes)).await?;

        tb.message(&PriceRequest { id: 7 }).publish().await?;
        tb.settle().await?;

        assert_eq!(*notes.lock().expect("notes"), ["7: broker down"]);
        tb.broker::<MemoryBroker>()
            .subscriber("prices")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        Ok(())
    }
}

mod batch_error {
    use std::convert::Infallible;
    use std::error::Error;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{BrokerDown, Payment};

    /// The payments whose copy was lost, kept where the test reads them.
    type Lost = Arc<Mutex<Vec<u64>>>;

    // --8<-- [start:batch]
    const RECHECK: Duration = Duration::from_secs(5);

    #[subscriber("payments")]
    async fn reconcile_all(
        payments: &[Payment],
        ctx: &mut Context<'_, (), Lost>,
    ) -> Vec<HandlerOutcome> {
        payments
            .iter()
            .map(|payment| {
                let (id, lost) = (payment.id, Arc::clone(ctx.state()));
                // Each element's `.error` receives the failure of that element's copy.
                HandlerOutcome::retry_after(RECHECK).error(async move |failures: Failures| {
                    for failed in failures {
                        tracing::error!(id, error = %failed.error(), "the copy is lost");
                        lost.lock().expect("lost").push(id);
                    }
                })
            })
            .collect()
    }
    // --8<-- [end:batch]

    fn app(broker: MemoryBroker, lost: &Lost) -> impl App<State = Lost> {
        let lost = Arc::clone(lost);
        RustStream::new(AppInfo::new("payments", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(lost))
            .publish_layer(BrokerDown)
            .with_broker(broker, |b| {
                // The first attempt is the cap, so each retry becomes a dead letter.
                b.include(reconcile_all.batch(nonzero!(2)))
                    .max_attempts(nonzero!(1u32))
                    .dead_letter("payments.dead")
                    .out_retry(Publish)
            })
    }

    #[tokio::test(start_paused = true)]
    async fn the_lost_copies_of_a_batch_reach_the_handler() -> Result<(), Box<dyn Error>> {
        let lost = Lost::default();
        let broker = MemoryBroker::new();
        let publisher = broker.publisher();
        let tb = TestApp::start(app(broker, &lost)).await?;

        // Both queued before the subscriber runs, so they arrive as one batch.
        for id in [1, 2] {
            publisher.message(&Payment { id }).publish().await?;
        }
        tb.settle().await?;

        tb.broker::<MemoryBroker>()
            .subscriber("payments")
            .assert_called_once()
            .assert_batch_sizes(&[2]);
        let mut lost = lost.lock().expect("lost").clone();
        lost.sort_unstable();
        assert_eq!(lost, [1, 2]);
        Ok(())
    }
}

fn main() {}
