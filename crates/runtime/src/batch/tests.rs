use alloc::boxed::Box;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::future::ready;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Mutex;
// With `otel`, the parent's import reaches the tests through `super::*`.
#[cfg(not(feature = "otel"))]
use std::sync::OnceLock;

use futures::StreamExt;
use tokio::{task, time};
use tokio_util::task::TaskTracker;

use crate::testkit::{Tracked, copying};

use super::super::dispatch::RETRY_COUNT_HEADER;
use super::super::input::Decoded;
use super::*;
use crate::codec::{CodecError, JsonCodec};
use crate::testkit::Shutdown;
use crate::testkit::batch::{publish_numbers, publish_payloads, pull_batch};
use crate::testkit::log_capture;
use crate::{AckError, HeaderSet, IncomingMessage, Name, Subscriber, SubscriptionSource};
use crate::{Input, SoloDeserialized};
use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker, MemoryMessage, MemorySubscriber};

#[tokio::test]
async fn per_element_outcomes_settle_individually() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("selective");
    publish_numbers(&broker, "selective", &[0, 1, 2]).await;

    // 0 acks, 1 retries, 2 drops: only 1 may come back.
    let handler = typed_batch(JsonCodec, |batch: &[u32], _ctx: &mut Context| {
        let outcomes: Vec<HandlerOutcome> = batch
            .iter()
            .map(|n| match n {
                1 => HandlerOutcome::retry(),
                2 => HandlerOutcome::drop(),
                _ => HandlerOutcome::ack(),
            })
            .collect();
        async move { outcomes }
    });

    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("selective", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut sub).await;
    assert_eq!(batch.len(), 3);
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    let redelivered = pull_batch(&mut sub).await;
    let payloads: Vec<&[u8]> = redelivered.iter().map(IncomingMessage::payload).collect();
    assert_eq!(payloads, [b"1"]);
    for msg in redelivered {
        Settle::ack(msg).await.unwrap();
    }
    let mut stream = core::pin::pin!(sub.stream());
    assert!(futures::poll!(stream.next()).is_pending());
}

/// What happened to a batch's deliveries and continuations, in order.
type SettleLog = Arc<Mutex<Vec<String>>>;

/// A delivery that records its settlement. It yields first, so a task already spawned on a
/// single-threaded runtime runs before the settlement is recorded.
struct LoggedMessage {
    payload: &'static str,
    log: SettleLog,
}

impl LoggedMessage {
    fn batch(payloads: &[&'static str], log: &SettleLog) -> Vec<Self> {
        payloads
            .iter()
            .map(|&payload| Self {
                payload,
                log: Arc::clone(log),
            })
            .collect()
    }

    async fn settled(self, how: &str) -> Result<(), AckError> {
        task::yield_now().await;
        let entry = format!("{how} {}", self.payload);
        self.log.lock().expect("log mutex poisoned").push(entry);
        Ok(())
    }
}

impl IncomingMessage for LoggedMessage {
    fn payload(&self) -> &[u8] {
        self.payload.as_bytes()
    }

    fn headers(&self) -> &HeaderSet {
        static EMPTY: OnceLock<HeaderSet> = OnceLock::new();
        EMPTY.get_or_init(HeaderSet::new)
    }
}

impl Settle for LoggedMessage {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.settled("ack")
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.settled(if requeue { "requeue" } else { "drop" })
    }
}

// The current-thread runtime, so the order of the log is the order the adapter chose.
#[tokio::test]
async fn per_element_continuations_run_after_settle() {
    // Element 0 acks with a continuation; element 1 retries with no continuation.
    let log = SettleLog::default();
    let continued = Arc::clone(&log);
    let handler = typed_batch(JsonCodec, move |batch: &[u32], _ctx: &mut Context| {
        let outcomes: Vec<HandlerOutcome> = batch
            .iter()
            .map(|n| {
                if *n == 0 {
                    let log = Arc::clone(&continued);
                    HandlerOutcome::ack().and_after(async move {
                        log.lock()
                            .expect("log mutex poisoned")
                            .push("continuation".to_owned());
                    })
                } else {
                    HandlerOutcome::retry()
                }
            })
            .collect();
        async move { outcomes }
    });

    let tasks = TaskTracker::new();
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(tasks.clone());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("after-batch", &headers, &state, (), &delivery);
    let batch = LoggedMessage::batch(&["0", "1"], &log);
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;
    tasks.close();
    tasks.wait().await;

    let log = log.lock().expect("log mutex poisoned").clone();
    let at = |entry: &str| {
        log.iter()
            .position(|logged| logged == entry)
            .unwrap_or_else(|| panic!("{entry} is missing from {log:?}"))
    };
    assert!(at("ack 0") < at("continuation"), "{log:?}");
    assert!(log.iter().any(|logged| logged == "requeue 1"), "{log:?}");
}

#[tokio::test]
async fn unmatched_remainder_is_retried() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("short");
    publish_numbers(&broker, "short", &[0, 1, 2]).await;

    // A buggy handler returning one outcome for a batch of three: the unmatched two retry.
    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(vec![HandlerOutcome::ack()])
    });

    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("short", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut sub).await;
    assert_eq!(batch.len(), 3);
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    let redelivered = pull_batch(&mut sub).await;
    let payloads: Vec<&[u8]> = redelivered.iter().map(IncomingMessage::payload).collect();
    assert_eq!(payloads, [b"1", b"2"]);
    for msg in redelivered {
        Settle::ack(msg).await.unwrap();
    }
}

// Paused time (current-thread runtime): the per-element delay auto-advances.
#[tokio::test(start_paused = true)]
async fn per_element_outcomes_carry_delays() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("delayed");
    publish_numbers(&broker, "delayed", &[0, 1]).await;

    // 0 acks; 1 retries no sooner than five seconds from now.
    let handler = typed_batch(JsonCodec, |batch: &[u32], _ctx: &mut Context| {
        let outcomes: Vec<HandlerOutcome> = batch
            .iter()
            .map(|n| match n {
                1 => HandlerOutcome::retry_after(Duration::from_secs(5)),
                _ => HandlerOutcome::ack(),
            })
            .collect();
        async move { outcomes }
    });

    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("delayed", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut sub).await;
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    let mut stream = core::pin::pin!(sub.stream());
    assert!(futures::poll!(stream.next()).is_pending());
    time::advance(Duration::from_secs(5)).await;
    task::yield_now().await;

    let redelivered = stream.next().await.unwrap().unwrap();
    assert_eq!(IncomingMessage::payload(&redelivered), b"1");
    Settle::ack(redelivered).await.unwrap();
}

#[tokio::test]
async fn uniform_outcome_settles_the_whole_batch() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("uniform");
    publish_numbers(&broker, "uniform", &[0, 1]).await;

    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(HandlerOutcome::retry())
    });

    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("uniform", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut sub).await;
    assert_eq!(batch.len(), 2);
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    let redelivered = pull_batch(&mut sub).await;
    assert_eq!(redelivered.len(), 2);
    for msg in redelivered {
        Settle::ack(msg).await.unwrap();
    }
}

fn uniform_outcome(result: BatchResult) -> HandlerResult {
    match result {
        BatchResult::Uniform(outcome) => outcome.outcome(),
        other => panic!("expected a uniform settlement, got {other:?}"),
    }
}

fn per_element_outcomes(result: BatchResult) -> Vec<HandlerResult> {
    match result {
        BatchResult::PerElement(settles) => settles.iter().map(HandlerOutcome::outcome).collect(),
        other => panic!("expected per-element settlements, got {other:?}"),
    }
}

/// Every handler return shape maps onto the settlement the dispatcher applies. The `Result`
/// forms are the interesting ones: an error drops the batch (it is not replayed), while the
/// `Ok` payload decides on its own.
#[test]
fn handler_returns_map_onto_settlements() {
    assert_eq!(
        uniform_outcome(BatchResult::Uniform(HandlerOutcome::retry()).into_batch_result()),
        HandlerResult::retry(),
    );
    assert_eq!(
        uniform_outcome(HandlerOutcome::retry().into_batch_result()),
        HandlerResult::retry(),
    );
    assert_eq!(uniform_outcome(().into_batch_result()), HandlerResult::Ack);
    assert_eq!(
        uniform_outcome(Ok::<(), &str>(()).into_batch_result()),
        HandlerResult::Ack,
    );
    assert_eq!(
        uniform_outcome(Err::<(), &str>("boom").into_batch_result()),
        HandlerResult::drop(),
    );
    assert_eq!(
        uniform_outcome(Ok::<_, &str>(HandlerOutcome::retry()).into_batch_result()),
        HandlerResult::retry(),
    );
    assert_eq!(
        uniform_outcome(Err::<HandlerOutcome, &str>("boom").into_batch_result()),
        HandlerResult::drop(),
    );
    assert_eq!(
        per_element_outcomes(vec![HandlerOutcome::ack()].into_batch_result()),
        [HandlerResult::Ack],
    );
    assert_eq!(
        per_element_outcomes(vec![HandlerOutcome::drop()].into_batch_result()),
        [HandlerResult::drop()],
    );
}

/// A definition that fills in nothing but the required items, to pin what the trait's own
/// defaults contribute to a registration.
struct BareBatch;

impl BatchDef for BareBatch {
    type Input = Decoded<u32>;
    type Context = ();
    type Handler = ();
    type Source = Name;

    fn source(&self) -> Self::Source {
        Name::new("bare")
    }

    fn into_handler(self) -> Self::Handler {}
}

#[test]
fn batch_def_defaults_register_without_documentation() {
    let def = BareBatch;
    // The mount site names the registration after the def's own source.
    let source = def.source();
    let name = SubscriptionSource::<ConnectedMemoryBroker>::name(&source);
    let meta = batch_metadata(name, &def);

    assert_eq!(meta.name, "bare");
    assert_eq!(meta.input_type, "u32");
    assert!(meta.description.is_none());
    assert!(meta.payload_schema.is_none());
    assert!(meta.headers_schema.is_none());
    assert!(meta.message_name.is_none());
    assert!(meta.message_description.is_none());
    assert_eq!(def.workers(), Workers::sequential());
    assert_eq!(def.failure_policies(), FailurePolicies::default());
}

#[test]
fn typed_batch_debug_reports_the_decode_policy() {
    let handler =
        typed_batch::<MemoryMessage, u32, _, _>(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
            ready(HandlerOutcome::ack())
        })
        .with_decode(FailurePolicy::Retry);

    let rendered = format!("{handler:?}");
    assert!(rendered.contains("TypedBatch"), "{rendered}");
    assert!(rendered.contains("Retry"), "{rendered}");
}

/// A `fail_fast` decode policy tears the service down through the context's shutdown handle,
/// drops the offending element (it is not requeued into the failure) and still hands the
/// decodable rest to the handler.
#[tokio::test]
async fn fail_fast_decode_tears_down_and_drops_the_element() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("ff-batch");
    publish_payloads(&broker, "ff-batch", &[b"1", b"not json"]).await;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let collected = Arc::clone(&seen);
    let handler = typed_batch(JsonCodec, move |batch: &[u32], _ctx: &mut Context| {
        collected.lock().unwrap().extend_from_slice(batch);
        async { HandlerOutcome::ack() }
    })
    .with_decode(FailurePolicy::FailFast);

    let shutdown = Shutdown::new();
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx =
        Context::new("ff-batch", &headers, &state, (), &delivery).with_failfast(&shutdown);
    let batch = pull_batch(&mut sub).await;
    assert_eq!(batch.len(), 2);
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    assert!(shutdown.is_cancelled(), "a fail-fast decode must tear down");
    let failure = shutdown.peek_failure().expect("a failure must be recorded");
    assert!(failure.contains("ff-batch"), "{failure}");
    assert!(failure.contains("batch decode failed"), "{failure}");
    assert_eq!(*seen.lock().unwrap(), [1]);

    // The undecodable element was dropped, not requeued into the same failure.
    let mut stream = core::pin::pin!(sub.stream());
    assert!(futures::poll!(stream.next()).is_pending());
}

/// The buffer a batch was handed over in keeps the room for a whole batch once its undecodable
/// elements are settled and taken out: the broker fills it next, and a buffer that shrank to the
/// accepted rest would make that fill allocate again.
#[tokio::test]
async fn a_batch_keeps_its_room_once_its_rejected_elements_are_taken_out() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("room-batch");
    publish_payloads(&broker, "room-batch", &[b"not json", b"nor this"]).await;

    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(HandlerOutcome::ack())
    });
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("room-batch", &headers, &state, (), &delivery);
    let mut batch = Vec::with_capacity(8);
    batch.extend(pull_batch(&mut sub).await);
    assert_eq!(batch.len(), 2);
    let mut batch = Collected::from(batch);
    <_ as BatchHandler<Vec<_>, (), ()>>::handle_batch(
        &handler,
        &mut batch,
        &mut Vec::new(),
        &mut ctx,
        &host,
    )
    .await;

    let left = &batch.deliveries;
    assert!(left.is_empty());
    assert!(left.capacity() >= 8, "room left: {}", left.capacity());
}

/// A delivery whose settlement always fails: the memory broker's own ack cannot fail, so the
/// ack-failure path needs a delivery that refuses.
struct UnsettleableMessage(Arc<AtomicUsize>);

impl IncomingMessage for UnsettleableMessage {
    fn payload(&self) -> &[u8] {
        b"0"
    }

    fn headers(&self) -> &HeaderSet {
        static EMPTY: OnceLock<HeaderSet> = OnceLock::new();
        EMPTY.get_or_init(HeaderSet::new)
    }
}

impl Settle for UnsettleableMessage {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        ready(Err(AckError::Timeout))
    }

    fn nack(self, _requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        ready(Err(AckError::Timeout))
    }
}

/// One delivery refusing its ack is a logged diagnostic, not a fatal: the rest of the batch is
/// still settled.
#[tokio::test]
async fn a_refused_ack_does_not_abort_the_batch() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let batch = vec![
        UnsettleableMessage(Arc::clone(&attempts)),
        UnsettleableMessage(Arc::clone(&attempts)),
    ];

    let mut batch = Collected::from(batch);
    settle_batch(
        &mut batch,
        &mut BatchResult::Uniform(HandlerOutcome::ack()),
        "refusing",
        &Delivery::<()>::empty(),
        &Tracked(TaskTracker::new()),
    )
    .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

/// The mismatch diagnostic names the subscription and both counts, so the handler bug behind a
/// short outcome vector is identifiable from the logs alone.
#[tokio::test]
async fn outcome_count_mismatch_is_logged_with_both_counts() {
    let (events, guard) = log_capture::start();

    let attempts = Arc::new(AtomicUsize::new(0));
    let batch = vec![
        UnsettleableMessage(Arc::clone(&attempts)),
        UnsettleableMessage(Arc::clone(&attempts)),
        UnsettleableMessage(Arc::clone(&attempts)),
    ];
    let mut batch = Collected::from(batch);
    settle_batch(
        &mut batch,
        &mut BatchResult::PerElement(vec![HandlerOutcome::ack()]),
        "short-batch",
        &Delivery::<()>::empty(),
        &Tracked(TaskTracker::new()),
    )
    .await;
    drop(guard);

    let mismatch = log_capture::find(
        &events,
        "per-element outcome count does not match the batch; \
             retrying the unmatched remainder",
    );
    assert_eq!(
        mismatch.get("subscription").map(String::as_str),
        Some("short-batch")
    );
    assert_eq!(mismatch.get("expected").map(String::as_str), Some("3"));
    assert_eq!(mismatch.get("returned").map(String::as_str), Some("1"));
}

/// The decode and ack-failure diagnostics carry the subscription (plus the element type and the
/// broker error), so a failure is attributable without a second run.
#[tokio::test]
async fn decode_and_ack_failures_are_logged_with_their_subscription() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("diag-batch");
    publish_payloads(&broker, "diag-batch", &[b"not json"]).await;

    let (events, guard) = log_capture::start();
    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(HandlerOutcome::ack())
    });
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("diag-batch", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut sub).await;
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    settle_batch(
        &mut Collected::from(vec![UnsettleableMessage(Arc::new(AtomicUsize::new(0)))]),
        &mut BatchResult::Uniform(HandlerOutcome::ack()),
        "diag-batch",
        &Delivery::<()>::empty(),
        &Tracked(TaskTracker::new()),
    )
    .await;
    drop(guard);

    let decode = log_capture::find(&events, "codec decode failed");
    assert_eq!(
        decode.get("subscription").map(String::as_str),
        Some("diag-batch")
    );
    assert_eq!(decode.get("message_type").map(String::as_str), Some("u32"));

    let ack = log_capture::find(&events, "ack / nack failed");
    assert_eq!(
        ack.get("subscription").map(String::as_str),
        Some("diag-batch")
    );
    assert_eq!(
        ack.get("error").map(String::as_str),
        Some(AckError::Timeout.to_string().as_str())
    );
}

/// A batch element its broker could not read settles by the decode policy, and the warning names
/// the subscription, the element type and the error the broker reported. Every batch lane asks
/// through the same place, so one element stands for all of them.
#[test]
fn a_reported_element_is_logged_with_its_subscription_type_and_error() {
    use crate::input::REPORTED;
    use crate::testkit::unreadable::{REASON, Unreadable};

    let (events, guard) = log_capture::start();
    let state = ();
    let delivery = Delivery::empty();
    let headers = HeaderSet::new();
    let ctx = Context::new("diag-batch", &headers, &state, (), &delivery);
    let outcome = reported(&Unreadable::new(b"7"), "u32", FailurePolicy::Skip, &ctx);
    drop(guard);

    assert_eq!(outcome, Some(HandlerResult::Ack));
    let event = log_capture::find(&events, REPORTED);
    assert_eq!(
        event.get("subscription").map(String::as_str),
        Some("diag-batch")
    );
    assert_eq!(event.get("message_type").map(String::as_str), Some("u32"));
    assert_eq!(
        event.get("error").map(String::as_str),
        Some(format!("decode failed: {REASON}").as_str())
    );
}

/// A self-deserializing element, for the deserialized batch adapter below: a view over the
/// payload that rejects an empty one, so the construction-failure path is exercisable.
struct Frame<'a>(&'a [u8]);

impl Deserialized for Frame<'_> {
    type Output<'a> = Frame<'a>;
    type Error = CodecError;

    fn from_payload(payload: &[u8]) -> Result<Frame<'_>, Self::Error> {
        if payload.is_empty() {
            return Err(CodecError::Decode(Box::from("empty frame")));
        }
        Ok(Frame(payload))
    }
}

impl Input for Frame<'_> {
    type Axis = SoloDeserialized<Frame<'static>>;
}

/// The payloads each call of a batch handler was lent, one entry per call.
type Calls = Arc<Mutex<Vec<Vec<Vec<u8>>>>>;

/// A batch handler over self-constructed payload views, for the adapter below.
struct Frames(Calls);

impl<'p> SliceHandler<Frame<'p>> for Frames {
    fn handle_slice(
        &self,
        batch: &[Frame<'p>],
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = BatchResult> {
        self.0
            .lock()
            .expect("frames mutex poisoned")
            .push(batch.iter().map(|frame| frame.0.to_vec()).collect());
        ready(BatchResult::Uniform(HandlerOutcome::ack()))
    }
}

#[tokio::test]
async fn a_deserialized_batch_lends_the_payloads_and_settles_the_deliveries() {
    let seen = Calls::default();
    let handler = DeserializedBatch::<_, Frame<'static>, _>::over(Frames(Arc::clone(&seen)));
    assert!(format!("{handler:?}").contains("DeserializedBatch"));

    let log = SettleLog::default();
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("raw-batch", &headers, &state, (), &delivery);
    let batch = LoggedMessage::batch(&["one", "two"], &log);
    handled(&handler, batch, &mut (), &mut ctx, &host).await;

    assert_eq!(*seen.lock().unwrap(), [[b"one".to_vec(), b"two".to_vec()]]);
    assert_eq!(*log.lock().unwrap(), ["ack one", "ack two"]);
}

#[tokio::test]
async fn an_empty_deserialized_batch_reaches_no_handler() {
    let seen = Calls::default();
    let handler = DeserializedBatch::<_, Frame<'static>, _>::over(Frames(Arc::clone(&seen)));

    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("raw-batch", &headers, &state, (), &delivery);
    handled(
        &handler,
        Vec::<MemoryMessage>::new(),
        &mut (),
        &mut ctx,
        &host,
    )
    .await;

    assert_eq!(*seen.lock().unwrap(), Vec::<Vec<Vec<u8>>>::new());
}

/// An element whose construction fails is settled by the decode policy and never reaches the
/// batch; the constructed rest does, exactly like a codec decode failure on the typed path.
#[tokio::test]
async fn a_failed_construction_is_settled_and_the_rest_reach_the_batch() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("raw-batch");
    publish_payloads(&broker, "raw-batch", &[b"one", b"", b"two"]).await;

    let seen = Calls::default();
    let handler = DeserializedBatch::<_, Frame<'static>, _>::over(Frames(Arc::clone(&seen)))
        .with_decode(FailurePolicy::Drop);

    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("raw-batch", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut sub).await;
    handled(&handler, batch, &mut (), &mut ctx, &host).await;

    assert_eq!(*seen.lock().unwrap(), [[b"one".to_vec(), b"two".to_vec()]]);
}

/// A delivery with no native delayed redelivery: `supports_nack_after` stays at the trait default
/// (`false`), which is what nearly every broker ships, so a `retry_after` settlement has to take
/// the runtime's broker-agnostic fallback. The memory broker's own message answers `true` and
/// would settle natively, hiding the fallback these tests are about.
struct PlainMessage {
    payload: Bytes,
    dropped: Arc<AtomicUsize>,
}

impl PlainMessage {
    /// One delivery per payload, all counting their drops into `dropped`.
    fn batch(payloads: &[&'static [u8]], dropped: &Arc<AtomicUsize>) -> Vec<Self> {
        payloads
            .iter()
            .map(|payload| Self {
                payload: Bytes::from_static(payload),
                dropped: Arc::clone(dropped),
            })
            .collect()
    }
}

impl IncomingMessage for PlainMessage {
    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn headers(&self) -> &HeaderSet {
        static EMPTY: OnceLock<HeaderSet> = OnceLock::new();
        EMPTY.get_or_init(HeaderSet::new)
    }
}

impl Settle for PlainMessage {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        ready(Ok(()))
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        if !requeue {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
        ready(Ok(()))
    }
}

/// The delay every fallback test defers by. Its only requirement is being far enough from zero
/// that the paused clock has to move for the deferred copy to land.
const DEFER: Duration = Duration::from_secs(30);

/// Reads the `expected` deferred copies the fallback re-published, as (payload, retry count)
/// pairs sorted by payload, and asserts nothing else was published.
///
/// The clock is paused, so it advances only when the runtime runs dry - which is exactly when the
/// deferred task is parked on its timer. The outer timeout is another such timer, far past the
/// fallback's, so a lost copy fails the test instead of hanging it.
async fn deferred_copies(
    sub: &mut MemorySubscriber,
    expected: usize,
) -> Vec<(Vec<u8>, Option<String>)> {
    let mut stream = core::pin::pin!(sub.stream());
    let mut copies = Vec::with_capacity(expected);
    for _ in 0..expected {
        let msg = time::timeout(DEFER * 100, stream.next())
            .await
            .expect("the deferred re-publish is the only retry an unsettled delivery gets")
            .expect("the subscriber outlives the deferred publish")
            .expect("the memory broker delivers what it accepted");
        copies.push((
            IncomingMessage::payload(&msg).to_vec(),
            IncomingMessage::headers(&msg)
                .get_str(RETRY_COUNT_HEADER)
                .map(str::to_owned),
        ));
        // Settled, because a delivery dropped unsettled comes back.
        Settle::ack(msg)
            .await
            .expect("the memory broker acknowledges");
    }
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "no copy beyond the expected ones"
    );
    copies.sort();
    copies
}

/// A uniform `retry_after` over a batch of deliveries without native delayed redelivery: every
/// element is dropped and re-published after the delay, rather than settled with an unsupported
/// `nack_after` and lost. Covers the uniform arm of `settle_batch`.
#[tokio::test(start_paused = true)]
async fn a_uniform_batch_retry_after_defers_a_republish() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("orders");
    let delivery = Delivery::empty();
    let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(HandlerOutcome::retry_after(DEFER))
    });
    let dropped = Arc::new(AtomicUsize::new(0));
    let state = ();
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    handled(
        &handler,
        PlainMessage::batch(&[b"1", b"2"], &dropped),
        &mut Vec::new(),
        &mut ctx,
        &host,
    )
    .await;

    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    assert_eq!(
        deferred_copies(&mut sub, 2).await,
        [
            (b"1".to_vec(), Some("1".to_owned())),
            (b"2".to_vec(), Some("1".to_owned())),
        ],
    );
}

/// A per-element `retry_after` next to an ack: only the deferred element comes back, and only
/// after the delay. Covers the per-element arm of `settle_batch`.
#[tokio::test(start_paused = true)]
async fn a_per_element_batch_retry_after_defers_only_its_own_element() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("orders");
    let delivery = Delivery::empty();
    let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(vec![
            HandlerOutcome::retry_after(DEFER),
            HandlerOutcome::ack(),
        ])
    });
    let dropped = Arc::new(AtomicUsize::new(0));
    let state = ();
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    handled(
        &handler,
        PlainMessage::batch(&[b"1", b"2"], &dropped),
        &mut Vec::new(),
        &mut ctx,
        &host,
    )
    .await;

    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(
        deferred_copies(&mut sub, 1).await,
        [(b"1".to_vec(), Some("1".to_owned()))],
    );
}

/// An element the codec could not decode, under a `retry_after` decode policy: the rejection is
/// deferred rather than dropped on the floor. Covers the decode-rejection settle in
/// `decode_batch`.
#[tokio::test(start_paused = true)]
async fn a_deferred_decode_rejection_is_republished() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("orders");
    let delivery = Delivery::empty();
    let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(HandlerOutcome::ack())
    })
    .with_decode(FailurePolicy::RetryAfter(DEFER));
    let dropped = Arc::new(AtomicUsize::new(0));
    let state = ();
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    handled(
        &handler,
        PlainMessage::batch(&[b"not json", b"1"], &dropped),
        &mut Vec::new(),
        &mut ctx,
        &host,
    )
    .await;

    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(
        deferred_copies(&mut sub, 1).await,
        [(b"not json".to_vec(), Some("1".to_owned()))],
    );
}

/// A batch handler over self-constructed payload views that defers every element it is given,
/// for the split-batch test below.
struct DeferFrames;

impl<'p> SliceHandler<Frame<'p>> for DeferFrames {
    fn handle_slice(
        &self,
        batch: &[Frame<'p>],
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = BatchResult> {
        ready(BatchResult::PerElement(
            batch
                .iter()
                .map(|_| HandlerOutcome::retry_after(DEFER))
                .collect(),
        ))
    }
}

/// A batch whose rejected element was deferred past the handler call, with both the rejection and
/// the handler's own outcome asking for `retry_after`: each takes the fallback on its own. Covers
/// both settling steps of a split batch - the rejected element and the accepted remainder.
#[tokio::test(start_paused = true)]
async fn a_split_batch_defers_the_rejected_and_the_accepted_alike() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("orders");
    let delivery = Delivery::empty();
    let host = copying(Tracked(TaskTracker::new()), broker.publisher(), "orders");

    // The middle element is empty, which `Frame` refuses to construct from.
    let handler = DeserializedBatch::<_, Frame<'static>, _>::over(DeferFrames)
        .with_decode(FailurePolicy::RetryAfter(DEFER));
    let dropped = Arc::new(AtomicUsize::new(0));
    let state = ();
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    handled(
        &handler,
        PlainMessage::batch(&[b"one", b"", b"two"], &dropped),
        &mut (),
        &mut ctx,
        &host,
    )
    .await;

    assert_eq!(dropped.load(Ordering::SeqCst), 3);
    assert_eq!(
        deferred_copies(&mut sub, 3).await,
        [
            (Vec::new(), Some("1".to_owned())),
            (b"one".to_vec(), Some("1".to_owned())),
            (b"two".to_vec(), Some("1".to_owned())),
        ],
    );
}

/// Recording the batch-size histogram costs a batch no allocation: the destination attribute
/// belongs to the subscription, built when it opens, not to each batch it decodes.
#[cfg(feature = "otel")]
#[test]
fn recording_the_batch_size_allocates_nothing_per_batch() {
    use std::iter;

    use allocation_counter::measure;
    use futures::FutureExt;

    let attempts = Arc::new(AtomicUsize::new(0));
    let batch = || -> Vec<UnsettleableMessage> {
        iter::repeat_with(|| UnsettleableMessage(Arc::clone(&attempts)))
            .take(4)
            .collect()
    };
    let state = ();
    let delivery = Delivery::<()>::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("sized", &headers, &state, (), &delivery);
    let mut values = Vec::new();
    let mut decode = |batch: &mut Collected<_>| {
        decode_batch::<_, Decoded<u32>, _, _, _, _>(
            batch,
            &mut values,
            &JsonCodec,
            FailurePolicy::Drop,
            &mut ctx,
            &host,
        )
        .now_or_never()
        .expect("a batch that decodes whole settles nothing and never waits");
    };

    // The first batch gives the scratch buffer its room; what follows is the steady state.
    decode(&mut Collected::from(batch()));
    let mut accepted = Collected::from(batch());
    let counted = measure(|| decode(&mut accepted));

    assert_eq!(accepted.deliveries.len(), 4, "every element decodes");
    assert_eq!(
        counted.count_total, 0,
        "a decoded batch records its size without allocating"
    );
}

/// Takes the batch `slot` holds the way the dispatch loop does, naming the slot type the trait
/// leaves open.
fn load_with<H, Slot>(_handler: &H, taken: &mut H::Taken, slot: &mut Slot)
where
    H: BatchHandler<Slot>,
{
    H::load(taken, slot);
}

/// A worker's buffer for the batches of `handler`, as the dispatch loop allocates it.
pub(super) fn taken_for<H, Slot>(_handler: &H, size: NonZeroUsize) -> H::Taken
where
    H: BatchHandler<Slot>,
{
    H::taken(size)
}

#[tokio::test]
async fn a_vec_slot_hands_its_batch_over_without_moving_a_delivery() {
    let broker = MemoryBroker::new();
    let mut sub = broker.subscribe("traded");
    publish_numbers(&broker, "traded", &[0, 1, 2]).await;
    let mut slot = pull_batch(&mut sub).await;
    let filled = slot.as_ptr();

    let handler = typed_batch(JsonCodec, |_batch: &[u32], _ctx: &mut Context| {
        ready(HandlerOutcome::ack())
    });
    let size = NonZeroUsize::new(4).unwrap();
    let mut taken = taken_for::<_, Vec<MemoryMessage>>(&handler, size);
    let spare = taken.deliveries.as_ptr();
    load_with(&handler, &mut taken, &mut slot);

    // The deliveries stay where the broker put them: the two buffers traded places.
    assert_eq!(taken.deliveries.as_ptr(), filled);
    let payloads: Vec<&[u8]> = taken
        .deliveries
        .iter()
        .map(IncomingMessage::payload)
        .collect();
    assert_eq!(payloads, [b"0", b"1", b"2"]);
    assert_eq!(slot.len(), 0);
    assert_eq!(slot.as_ptr(), spare);
    assert!(slot.capacity() >= size.get());
    for msg in taken.deliveries {
        Settle::ack(msg).await.unwrap();
    }
}
