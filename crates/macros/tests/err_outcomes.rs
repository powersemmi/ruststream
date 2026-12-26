//! An outcome a `#[subscriber]` body returns in `Err` settles the message, one delivery or a batch,
//! while an `Err` of any other type drops it.

// The bodies leave through `?` on purpose: it is how a service hands an outcome back in `Err`.
#![allow(clippy::try_err)]

use std::convert::Infallible;
use std::error::Error;
use std::io;
use std::marker::PhantomData;
use std::num::ParseIntError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::runtime::{
    Outgoing as PublishedOutgoing, PublishLayer, PublishNext, PublishPipeline, RustStreamError,
};
use ruststream::testing::{Outcome, TestApp};
use serde::{Deserialize, Serialize};

const WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Outgoing, Serialize, Deserialize)]
struct Ticket {
    label: String,
}

fn ticket(label: &str) -> Ticket {
    Ticket {
        label: label.to_owned(),
    }
}

/// Whether the first delivery was already refused.
#[derive(Clone, Default)]
struct Seen(Arc<AtomicBool>);

impl Seen {
    /// Refuses the first delivery with `outcome` and lets every later one through.
    fn once(&self, outcome: HandlerOutcome) -> Result<(), HandlerOutcome> {
        if self.0.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        Err(outcome)
    }
}

/// What the continuations told, in the app's state.
type Log = Arc<Mutex<Vec<String>>>;

fn note(log: &Log, told: impl Into<String>) {
    log.lock().expect("log").push(told.into());
}

fn told(log: &Log) -> Vec<String> {
    log.lock().expect("log").clone()
}

// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn publish<State: Send + Sync + 'static>(tb: &TestApp<State>, label: &str, to: &str) {
    tb.message(&ticket(label))
        .to(to)
        .publish()
        .await
        .expect("publish");
}

/// The app that mounts `$mount` on a memory broker, with `$state` as its state.
macro_rules! service {
    ($state:expr, $mount:expr) => {{
        let state = $state;
        RustStream::new(AppInfo::new("err-outcomes", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(state))
            .with_broker(MemoryBroker::new(), $mount)
    }};
}

#[subscriber("err.later")]
async fn later(_ticket: &Ticket, ctx: &mut Context<'_, (), Seen>) -> Result<(), HandlerOutcome> {
    ctx.state().once(HandlerOutcome::retry_after(WAIT))?;
    Ok(())
}

#[subscriber("err.again")]
async fn again(_ticket: &Ticket, ctx: &mut Context<'_, (), Seen>) -> Result<(), HandlerOutcome> {
    ctx.state().once(HandlerOutcome::retry())?;
    Ok(())
}

#[subscriber("err.dropped")]
async fn dropped(_ticket: &Ticket) -> Result<(), HandlerOutcome> {
    Err(HandlerOutcome::drop())?;
    Ok(())
}

#[subscriber("err.acked")]
async fn acked(_ticket: &Ticket) -> Result<(), HandlerOutcome> {
    Err(HandlerOutcome::ack())?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_delayed_retry_in_err_comes_back_after_its_delay() {
    let tb = TestApp::start(service!(Seen::default(), |b| b.include(later)))
        .await
        .expect("start");

    publish(&tb, "a", "err.later").await;
    tb.broker::<MemoryBroker>()
        .subscriber("err.later")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(WAIT));

    tb.advance(WAIT).await.expect("advance");
    tb.broker::<MemoryBroker>()
        .subscriber("err.later")
        .assert_called(2)
        .settled(HandlerOutcome::ack());
}

#[tokio::test]
async fn a_retry_drop_or_ack_in_err_settles_the_delivery() {
    let tb = TestApp::start(service!(Seen::default(), |b| b
        .include(again)
        .include(dropped)
        .include(acked)))
    .await
    .expect("start");

    for name in ["err.again", "err.dropped", "err.acked"] {
        publish(&tb, "a", name).await;
    }
    tb.settle().await.expect("settle");

    let outcomes = |name| tb.broker::<MemoryBroker>().subscriber(name).outcomes();
    assert_eq!(outcomes("err.again"), [Outcome::Nack, Outcome::Ack]);
    assert_eq!(outcomes("err.dropped"), [Outcome::Drop]);
    assert_eq!(outcomes("err.acked"), [Outcome::Ack]);
}

#[subscriber("err.after")]
async fn after(_ticket: &Ticket, ctx: &mut Context<'_, (), Log>) -> Result<(), HandlerOutcome> {
    let log = Arc::clone(ctx.state());
    Err(HandlerOutcome::ack().and_after(async move { note(&log, "after") }))?;
    Ok(())
}

#[tokio::test]
async fn the_continuation_of_an_outcome_in_err_runs() {
    let log = Log::default();
    let tb = TestApp::start(service!(Arc::clone(&log), |b| b.include(after)))
        .await
        .expect("start");

    publish(&tb, "a", "err.after").await;
    tb.settle().await.expect("settle");

    assert_eq!(told(&log), ["after"]);
    tb.broker::<MemoryBroker>()
        .subscriber("err.after")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
}

/// A broker that refuses every publish of the app.
#[derive(Clone, Copy)]
struct BrokerDown;

impl PublishLayer for BrokerDown {
    // The trait declares the method `async`.
    #[allow(clippy::unused_async_trait_impl)]
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        _out: &'a mut PublishedOutgoing<'_>,
        _next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        Err(io::Error::other("broker down").into())
    }
}

#[subscriber("err.lost")]
async fn lost(_ticket: &Ticket, ctx: &mut Context<'_, (), Log>) -> Result<(), HandlerOutcome> {
    let log = Arc::clone(ctx.state());
    Err(
        HandlerOutcome::retry_after(WAIT).error(async move |failures: Failures| {
            note(&log, format!("lost {}", failures.len()));
        }),
    )?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_error_continuation_of_an_outcome_in_err_runs() {
    let log = Log::default();
    let state = Arc::clone(&log);
    let app = RustStream::new(AppInfo::new("err-outcomes", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .publish_layer(BrokerDown)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(lost)
                .max_attempts(nonzero!(1u32))
                .dead_letter("err.lost.dead")
                .out_retry(Publish)
        });
    let tb = TestApp::start(app).await.expect("start");

    publish(&tb, "a", "err.lost").await;
    tb.settle().await.expect("settle");

    assert_eq!(told(&log), ["lost 1"]);
}

#[subscriber("err.capped")]
async fn capped(_ticket: &Ticket) -> Result<(), HandlerOutcome> {
    Err(HandlerOutcome::retry())?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_cap_and_the_dead_letter_count_a_retry_in_err() {
    let tb = TestApp::start(service!((), |b| b
        .include(capped)
        .max_attempts(nonzero!(2u32))
        .dead_letter("err.capped.dead")
        .out_retry(Publish)))
    .await
    .expect("start");

    publish(&tb, "a", "err.capped").await;
    tb.settle().await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("err.capped")
        .assert_called(2);
    tb.broker::<MemoryBroker>()
        .published::<Ticket>("err.capped.dead")
        .assert_called_once();
}

/// `Ok` for an empty label, `Err` for any other.
#[subscriber("err.outcome")]
async fn outcome_arms(ticket: &Ticket) -> Result<HandlerOutcome, HandlerOutcome> {
    if ticket.label.is_empty() {
        return Ok(HandlerOutcome::drop());
    }
    Err(HandlerOutcome::ack())
}

#[tokio::test]
async fn both_arms_of_a_result_of_outcomes_settle_as_they_say() {
    let tb = TestApp::start(service!((), |b| b.include(outcome_arms)))
        .await
        .expect("start");

    publish(&tb, "", "err.outcome").await;
    publish(&tb, "a", "err.outcome").await;
    tb.settle().await.expect("settle");

    assert_eq!(
        tb.broker::<MemoryBroker>()
            .subscriber("err.outcome")
            .outcomes(),
        [Outcome::Drop, Outcome::Ack]
    );
}

/// The whole `Result` behind a name.
type Attempt = Result<(), HandlerOutcome>;

/// The same, with the error left open.
type Handled<E = HandlerOutcome> = Result<(), E>;

#[subscriber("err.alias")]
async fn aliased(_ticket: &Ticket) -> Attempt {
    Err(HandlerOutcome::ack())?;
    Ok(())
}

#[subscriber("err.defaulted")]
async fn defaulted(_ticket: &Ticket) -> Handled {
    Err(HandlerOutcome::ack())?;
    Ok(())
}

#[subscriber("err.parsed")]
async fn named_error(ticket: &Ticket) -> Handled<ParseIntError> {
    let _: u32 = ticket.label.parse()?;
    Ok(())
}

#[tokio::test]
async fn an_alias_of_the_result_is_read_as_the_type_it_names() {
    let tb = TestApp::start(service!((), |b| b
        .include(aliased)
        .include(defaulted)
        .include(named_error)))
    .await
    .expect("start");

    for name in ["err.alias", "err.defaulted", "err.parsed"] {
        publish(&tb, "a", name).await;
    }
    tb.settle().await.expect("settle");

    let outcomes = |name| tb.broker::<MemoryBroker>().subscriber(name).outcomes();
    assert_eq!(outcomes("err.alias"), [Outcome::Ack]);
    assert_eq!(outcomes("err.defaulted"), [Outcome::Ack]);
    assert_eq!(outcomes("err.parsed"), [Outcome::Drop]);
}

/// What a set of adapters may fail with.
trait Ports: Send + Sync + 'static {
    type Error: Send + 'static;

    fn check() -> Result<(), Self::Error>;
}

/// Adapters whose failure is the settlement itself.
struct Settling;

/// Adapters with an error of their own.
struct Plain;

impl Ports for Settling {
    type Error = HandlerOutcome;

    fn check() -> Result<(), HandlerOutcome> {
        Err(HandlerOutcome::ack())
    }
}

impl Ports for Plain {
    type Error = io::Error;

    fn check() -> Result<(), io::Error> {
        Err(io::Error::other("refused"))
    }
}

#[subscriber("err.ports")]
async fn ported<P: Ports>(_ticket: &Ticket) -> Result<(), P::Error> {
    P::check()?;
    Ok(())
}

#[subscriber("err.ports.outcome")]
async fn ported_outcome<P: Ports>(ticket: &Ticket) -> Result<HandlerOutcome, P::Error> {
    if ticket.label.is_empty() {
        return Ok(HandlerOutcome::drop());
    }
    P::check()?;
    Ok(HandlerOutcome::retry())
}

/// An error a handler names outright.
trait Refusal: Send + 'static {
    fn refusal() -> Self;
}

impl Refusal for HandlerOutcome {
    fn refusal() -> Self {
        Self::ack()
    }
}

impl Refusal for String {
    fn refusal() -> Self {
        "refused".to_owned()
    }
}

#[subscriber("err.bare")]
async fn bare<E: Refusal>(_ticket: &Ticket) -> Result<(), E> {
    Err(E::refusal())?;
    Ok(())
}

#[tokio::test]
async fn a_generic_handler_settles_by_the_error_it_is_mounted_with() {
    let settling = TestApp::start(service!((), |b| b
        .include(ported::<Settling, _>)
        .include(ported_outcome::<Settling, _>)
        .include(bare::<HandlerOutcome, _>)))
    .await
    .expect("start");
    let plain = TestApp::start(service!((), |b| b
        .include(ported::<Plain, _>)
        .include(ported_outcome::<Plain, _>)
        .include(bare::<String, _>)))
    .await
    .expect("start");

    for (tb, expected) in [(&settling, Outcome::Ack), (&plain, Outcome::Drop)] {
        for name in ["err.ports", "err.ports.outcome", "err.bare"] {
            publish(tb, "a", name).await;
        }
        publish(tb, "", "err.ports.outcome").await;
        tb.settle().await.expect("settle");

        let outcomes = |name| tb.broker::<MemoryBroker>().subscriber(name).outcomes();
        assert_eq!(outcomes("err.ports"), [expected]);
        assert_eq!(outcomes("err.ports.outcome"), [expected, Outcome::Drop]);
        assert_eq!(outcomes("err.bare"), [expected]);
    }
}

/// A label nothing is known under, borrowed from the message.
struct Unknown<'a>(&'a str);

#[subscriber("err.unknown")]
async fn unknown(ticket: &Ticket) -> Result<(), Unknown<'_>> {
    let refused = Unknown(&ticket.label);
    if !refused.0.is_empty() {
        return Err(refused);
    }
    Ok(())
}

/// The same, naming the adapters that refused it.
struct Refused<'a, P>(&'a str, PhantomData<P>);

#[subscriber("err.refused")]
async fn refused<P: Ports>(ticket: &Ticket) -> Result<(), Refused<'_, P>> {
    let refused = Refused(&ticket.label, PhantomData);
    if !refused.0.is_empty() {
        return Err(refused);
    }
    Ok(())
}

#[tokio::test]
async fn an_error_of_any_other_type_drops_the_delivery() {
    let tb = TestApp::start(service!((), |b| b
        .include(unknown)
        .include(refused::<Settling, _>)))
    .await
    .expect("start");

    for name in ["err.unknown", "err.refused"] {
        publish(&tb, "a", name).await;
    }
    tb.settle().await.expect("settle");

    for name in ["err.unknown", "err.refused"] {
        tb.broker::<MemoryBroker>()
            .subscriber(name)
            .assert_called_once()
            .settled(HandlerOutcome::drop());
    }
}

/// Adapters whose failure may borrow.
trait Lends: Send + Sync + 'static {
    type Error<'a>: Send;

    fn check() -> Result<(), Self::Error<'static>>;
}

impl Lends for Settling {
    type Error<'a> = HandlerOutcome;

    fn check() -> Result<(), HandlerOutcome> {
        Err(HandlerOutcome::ack())
    }
}

#[subscriber("err.static")]
async fn lent<P: Lends>(_ticket: &Ticket) -> Result<(), P::Error<'static>> {
    P::check()?;
    Ok(())
}

#[tokio::test]
async fn a_static_lifetime_in_the_error_type_keeps_the_outcome() {
    let tb = TestApp::start(service!((), |b| b.include(lent::<Settling, _>)))
        .await
        .expect("start");

    publish(&tb, "a", "err.static").await;
    tb.settle().await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber("err.static")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
}

/// Publishes `labels` before the subscriptions open, so each reads them as one batch.
async fn retained(labels: &[&str], subjects: &[&str]) -> MemoryBroker<Retaining> {
    let broker = MemoryBroker::retaining(Retention::Messages(nonzero!(8)));
    let publisher = broker.publisher();
    for subject in subjects {
        for label in labels {
            publisher
                .message(&ticket(label))
                .to(*subject)
                .publish()
                .await
                .expect("publish");
        }
    }
    broker
}

#[subscriber("batch.uniform")]
async fn batch_uniform(_tickets: &[Ticket]) -> Result<(), HandlerOutcome> {
    Err(HandlerOutcome::drop())?;
    Ok(())
}

#[subscriber("batch.acked")]
async fn batch_acked(_tickets: &[Ticket]) -> Result<(), HandlerOutcome> {
    Err(HandlerOutcome::ack())?;
    Ok(())
}

/// Retries the second element of a batch of two and drops every other, so the answers show in
/// which element comes back.
fn answers(len: usize) -> Vec<HandlerOutcome> {
    (0..len)
        .map(|index| {
            if len == 2 && index == 1 {
                HandlerOutcome::retry()
            } else {
                HandlerOutcome::drop()
            }
        })
        .collect()
}

#[subscriber("batch.each")]
async fn batch_each(tickets: &[Ticket]) -> Result<(), Vec<HandlerOutcome>> {
    Err(answers(tickets.len()))?;
    Ok(())
}

#[subscriber("batch.outcome")]
async fn batch_outcome(tickets: &[Ticket]) -> Result<HandlerOutcome, Vec<HandlerOutcome>> {
    if tickets.len() > 2 {
        return Ok(HandlerOutcome::drop());
    }
    Err(answers(tickets.len()))
}

#[subscriber("batch.parsed")]
async fn batch_parsed(tickets: &[Ticket]) -> Result<(), ParseIntError> {
    for ticket in tickets {
        let _: u32 = ticket.label.parse()?;
    }
    Ok(())
}

#[tokio::test]
async fn an_err_settles_a_batch_whole_or_element_by_element() {
    let subjects = [
        "batch.uniform",
        "batch.acked",
        "batch.each",
        "batch.outcome",
        "batch.parsed",
    ];
    let broker = retained(&["", "b"], &subjects).await;
    let app = RustStream::new(AppInfo::new("err-outcomes", "0.1.0")).with_broker(broker, |b| {
        let from_start = MemoryPosition::start();
        b.include(batch_uniform.batch(nonzero!(8)).start_at(from_start))
            .include(batch_acked.batch(nonzero!(8)).start_at(from_start))
            .include(batch_each.batch(nonzero!(8)).start_at(from_start))
            .include(batch_outcome.batch(nonzero!(8)).start_at(from_start))
            .include(batch_parsed.batch(nonzero!(8)).start_at(from_start))
    });
    let tb = TestApp::start(app).await.expect("start");
    tb.settle().await.expect("settle");

    let broker = tb.broker::<MemoryBroker<Retaining>>();
    let calls = |name| broker.subscriber(name);
    for (name, outcome) in [
        ("batch.uniform", HandlerOutcome::drop()),
        ("batch.acked", HandlerOutcome::ack()),
        ("batch.parsed", HandlerOutcome::drop()),
    ] {
        calls(name).assert_batch_sizes(&[2]).settled(outcome);
    }
    for name in ["batch.each", "batch.outcome"] {
        let seen = calls(name)
            .assert_batch_sizes(&[2, 1])
            .settled(HandlerOutcome::drop());
        assert_eq!(
            seen.received::<Ticket>(),
            [ticket(""), ticket("b"), ticket("b")]
        );
    }
}

/// What a set of adapters may fail a batch with.
trait Batched: Send + Sync + 'static {
    type Error: Send + 'static;

    fn check(len: usize) -> Result<(), Self::Error>;
}

impl Batched for Settling {
    type Error = HandlerOutcome;

    fn check(_: usize) -> Result<(), HandlerOutcome> {
        Err(HandlerOutcome::ack())
    }
}

/// Adapters that settle a batch element by element.
struct PerElement;

impl Batched for PerElement {
    type Error = Vec<HandlerOutcome>;

    fn check(len: usize) -> Result<(), Vec<HandlerOutcome>> {
        Err(answers(len))
    }
}

impl Batched for Plain {
    type Error = io::Error;

    fn check(_: usize) -> Result<(), io::Error> {
        Err(io::Error::other("refused"))
    }
}

#[subscriber("batch.ports")]
async fn batch_ported<P: Batched>(tickets: &[Ticket]) -> Result<(), P::Error> {
    P::check(tickets.len())?;
    Ok(())
}

#[subscriber("batch.ports.outcome")]
async fn batch_ported_outcome<P: Batched>(tickets: &[Ticket]) -> Result<HandlerOutcome, P::Error> {
    P::check(tickets.len())?;
    Ok(HandlerOutcome::retry())
}

/// Mounts both generic batch handlers over `P` and checks how each batch of two settled.
// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn ported_batches<P: Batched>(sizes: &[usize], outcome: fn() -> HandlerOutcome) {
    let broker = retained(&["a", "b"], &["batch.ports", "batch.ports.outcome"]).await;
    let app = RustStream::new(AppInfo::new("err-outcomes", "0.1.0")).with_broker(broker, |b| {
        let from_start = MemoryPosition::start();
        b.include(batch_ported::<P, _>.batch(nonzero!(8)).start_at(from_start))
            .include(
                batch_ported_outcome::<P, _>
                    .batch(nonzero!(8))
                    .start_at(from_start),
            )
    });
    let tb = TestApp::start(app).await.expect("start");
    tb.settle().await.expect("settle");

    for name in ["batch.ports", "batch.ports.outcome"] {
        tb.broker::<MemoryBroker<Retaining>>()
            .subscriber(name)
            .assert_batch_sizes(sizes)
            .settled(outcome());
    }
}

#[tokio::test]
async fn a_generic_batch_handler_settles_by_the_error_it_is_mounted_with() {
    ported_batches::<Settling>(&[2], HandlerOutcome::ack).await;
    ported_batches::<PerElement>(&[2, 1], HandlerOutcome::drop).await;
    ported_batches::<Plain>(&[2], HandlerOutcome::drop).await;
}

/// No entry for the one element of its batch.
#[subscriber("short.plain")]
async fn short_plain(_tickets: &[Ticket]) -> Vec<HandlerOutcome> {
    Vec::new()
}

#[subscriber("short.err")]
async fn short_err(_tickets: &[Ticket]) -> Result<(), Vec<HandlerOutcome>> {
    Err(Vec::new())
}

/// Two entries for the one element of its batch.
#[subscriber("long.plain")]
async fn long_plain(_tickets: &[Ticket]) -> Vec<HandlerOutcome> {
    vec![HandlerOutcome::ack(), HandlerOutcome::ack()]
}

#[subscriber("long.err")]
async fn long_err(_tickets: &[Ticket]) -> Result<(), Vec<HandlerOutcome>> {
    Err(vec![HandlerOutcome::ack(), HandlerOutcome::ack()])
}

/// Publishes one ticket to the batch subscription `name` and takes the panic its handler's vector
/// ends in, which stops the service.
// The test awaits it on its own task, so it need not be `Send`.
#[allow(clippy::future_not_send)]
async fn ends_in_a_panic(app: impl App<State = ()>, name: &str) {
    let tb = TestApp::start(app).await.expect("start");
    publish(&tb, "a", name).await;

    tb.broker::<MemoryBroker>()
        .subscriber(name)
        .assert_called_once()
        .panicked();
    tb.assert_shut_down();
    let stopped = tb.shutdown().await;
    assert!(
        matches!(stopped, Err(RustStreamError::Dispatch(_))),
        "{stopped:?}"
    );
}

#[tokio::test]
async fn a_wrong_length_vector_in_err_ends_as_the_plain_vector_does() {
    macro_rules! ends {
        ($handler:ident, $name:literal) => {
            ends_in_a_panic(
                RustStream::new(AppInfo::new("err-outcomes", "0.1.0"))
                    .with_broker(MemoryBroker::new(), |b| {
                        b.include($handler.batch(nonzero!(8)))
                    }),
                $name,
            )
            .await
        };
    }

    ends!(short_plain, "short.plain");
    ends!(short_err, "short.err");
    ends!(long_plain, "long.plain");
    ends!(long_err, "long.err");
}
