use alloc::format;
use alloc::sync::Arc;
use core::future::ready;
use core::sync::atomic::{AtomicUsize, Ordering};

use futures::StreamExt;
use tokio_util::task::TaskTracker;

use super::super::batch::handled;
use super::super::dispatch::Delivery;
use super::super::publish::{Transactional, TypedPublisher};
use super::*;
use crate::HeaderSet;
use crate::codec::JsonCodec;
use crate::input::Decoded;
use crate::testkit::Tracked;
use crate::testkit::batch::{publish_numbers, publish_payloads, pull_batch};
use crate::testkit::log_capture;
use crate::{
    FromFramework, IncomingMessage, Name, OutgoingMessage, Publisher, Subscriber,
    SubscriptionSource, Take,
};
use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryPublisher};
use ruststream_core::PublishOutcome;

struct Confirm {
    reply_to: &'static str,
    fail_with: Option<HandlerResult>,
    calls: Arc<AtomicUsize>,
}

impl Confirm {
    fn new(reply_to: &'static str) -> Self {
        Self {
            reply_to,
            fail_with: None,
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn failing(reply_to: &'static str, result: HandlerResult) -> Self {
        Self {
            fail_with: Some(result),
            ..Self::new(reply_to)
        }
    }

    fn calls(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.calls)
    }
}

impl BatchPublishingDef for Confirm {
    type Input = Decoded<u32>;
    type Injections = ();
    type Context = ();
    type Reply = u32;
    type Source = Name;

    fn source(&self) -> Self::Source {
        Name::new("orders")
    }

    fn reply_name(&self) -> &str {
        self.reply_to
    }
}

// Ignores the app state, so it is generic over it (mounts on any app).
impl<S: Send + Sync> BatchPublishingCall<S> for Confirm {
    fn call(
        &self,
        batch: &[u32],
        (): &(),
        _ctx: &mut Context<'_, (), S>,
    ) -> impl Future<Output = Result<Vec<u32>, BatchResult>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = self.fail_with.map_or_else(
            || Ok(batch.iter().map(|n| n * 10).collect()),
            |outcome| Err(BatchResult::Uniform(outcome.into())),
        );
        ready(result)
    }
}

/// A batch reply is one call for the batch the broker delivered: its replies publish together
/// (one transaction under a transactional publisher) and the batch settles once.
#[tokio::test]
async fn a_batch_reply_answers_for_the_whole_delivered_batch() {
    let broker = MemoryBroker::new();
    let mut input = broker.subscribe("orders");
    let mut replies = broker.subscribe("confirmations");

    let def = Confirm::new("confirmations");
    let calls = def.calls();
    let handler = BatchPublishingHandler {
        def,
        codec: JsonCodec,
        publisher: Transactional::live(TypedPublisher::with_codec(broker.publisher(), JsonCodec)),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };

    publish_numbers(&broker, "orders", &[1, 2, 3]).await;
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut input).await;
    assert_eq!(batch.len(), 3, "the whole batch is delivered at once");
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the delivered batch is one call, whatever its size",
    );
    let confirmed = pull_batch(&mut replies).await;
    let payloads: Vec<&[u8]> = confirmed.iter().map(IncomingMessage::payload).collect();
    assert_eq!(payloads, [b"10".as_slice(), b"20", b"30"]);
    for msg in confirmed {
        msg.ack().await.unwrap();
    }

    // Every element of the batch was acked, so nothing comes back.
    let mut stream = core::pin::pin!(input.stream());
    assert!(futures::poll!(stream.next()).is_pending());
}

#[tokio::test]
async fn handler_error_publishes_nothing_and_settles_the_batch() {
    let broker = MemoryBroker::new();
    let mut input = broker.subscribe("orders");
    let mut replies = broker.subscribe("confirmations");

    let handler = BatchPublishingHandler {
        def: Confirm::failing("confirmations", HandlerResult::retry()),
        codec: JsonCodec,
        publisher: Transactional::live(TypedPublisher::with_codec(broker.publisher(), JsonCodec)),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };

    publish_numbers(&broker, "orders", &[1, 2]).await;
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut input).await;
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    // Nothing was published, and the whole input batch is back for redelivery.
    let mut reply_stream = core::pin::pin!(replies.stream());
    assert!(futures::poll!(reply_stream.next()).is_pending());
    let redelivered = pull_batch(&mut input).await;
    assert_eq!(redelivered.len(), 2);
    for msg in redelivered {
        msg.ack().await.unwrap();
    }
}

/// A definition filling in nothing but the required items registers without documentation: the
/// trait defaults contribute no description, no schema and no declared outgoing message.
#[test]
fn batch_publishing_def_defaults_register_without_documentation() {
    let def = Confirm::new("confirmations");
    let source = def.source();
    let name = SubscriptionSource::<ConnectedMemoryBroker>::name(&source);
    let meta = batch_publishing_metadata(name, &def);

    assert_eq!(meta.name, "orders");
    assert_eq!(meta.input_type, "u32");
    assert_eq!(meta.output_type, Some("u32"));
    assert!(meta.description.is_none());
    assert!(meta.payload_schema.is_none());
    assert!(meta.headers_schema.is_none());
    assert!(meta.message_name.is_none());
    assert!(meta.message_description.is_none());
    assert!(meta.outgoing.is_empty());
    assert_eq!(def.workers(), Workers::sequential());
    assert_eq!(def.failure_policies(), FailurePolicies::default());
}

/// The mounted handler keeps its wiring out of Debug: it holds a live connection, and a
/// registration dump must not print one.
#[test]
fn handler_debug_hides_the_wiring() {
    let handler = BatchPublishingHandler {
        def: Confirm::new("confirmations"),
        codec: JsonCodec,
        publisher: TypedPublisher::with_codec(MemoryBroker::new().publisher(), JsonCodec),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };
    assert_eq!(format!("{handler:?}"), "BatchPublishingHandler { .. }");
}

/// Every element of the batch failing to decode short-circuits: the handler is not invoked at
/// all (an empty slice is not a batch), and no reply is published for it.
#[tokio::test]
async fn a_fully_undecodable_batch_never_reaches_the_handler() {
    let broker = MemoryBroker::new();
    let mut input = broker.subscribe("orders");
    let mut replies = broker.subscribe("confirmations");

    let def = Confirm::new("confirmations");
    let calls = def.calls();
    let handler = BatchPublishingHandler {
        def,
        codec: JsonCodec,
        publisher: TypedPublisher::with_codec(broker.publisher(), JsonCodec),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };

    publish_payloads(&broker, "orders", &[b"not json", b"also not json"]).await;
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut input).await;
    assert_eq!(batch.len(), 2);
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let mut reply_stream = core::pin::pin!(replies.stream());
    assert!(futures::poll!(reply_stream.next()).is_pending());
    // Both elements were dropped by the decode policy, so nothing comes back either.
    let mut input_stream = core::pin::pin!(input.stream());
    assert!(futures::poll!(input_stream.next()).is_pending());
}

/// A publisher that fails every publish after the first `succeed_first`, to model a reply
/// publish failing part-way through a batch.
#[derive(Clone)]
struct HalfwayPublisher {
    inner: MemoryPublisher,
    succeed_first: usize,
    published: Arc<AtomicUsize>,
}

impl HalfwayPublisher {
    fn new(inner: MemoryPublisher, succeed_first: usize) -> Self {
        Self {
            inner,
            succeed_first,
            published: AtomicUsize::new(0).into(),
        }
    }
}

impl Publisher for HalfwayPublisher {
    // The bus underneath keeps what it is handed, and this one hands it straight on.
    type Payload = Take;
    type Error = MemoryError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, PayloadBuf>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, MemoryError, Take> {
        if self.published.fetch_add(1, Ordering::SeqCst) >= self.succeed_first {
            return Err(MemoryError::ShutDown.into());
        }
        self.inner.send(msg, options, by).await
    }
}

/// A failed reply publish acknowledges the whole batch: the handler already did its work for
/// every element, and a redelivery would do it again. With a plain (non-transactional) publisher
/// the replies published before the failure stay visible; the rest are lost.
#[tokio::test]
async fn a_failed_reply_publish_acks_the_whole_batch() {
    let broker = MemoryBroker::new();
    let mut input = broker.subscribe("orders");
    let mut replies = broker.subscribe("confirmations");

    let handler = BatchPublishingHandler {
        def: Confirm::new("confirmations"),
        codec: JsonCodec,
        publisher: TypedPublisher::with_codec(
            HalfwayPublisher::new(broker.publisher(), 1),
            JsonCodec,
        ),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };

    publish_numbers(&broker, "orders", &[1, 2]).await;
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut input).await;
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;

    let published = pull_batch(&mut replies).await;
    let payloads: Vec<&[u8]> = published.iter().map(IncomingMessage::payload).collect();
    assert_eq!(payloads, [b"10"]);
    for msg in published {
        msg.ack().await.unwrap();
    }

    assert!(
        futures::FutureExt::now_or_never(pull_batch(&mut input)).is_none(),
        "the batch is acknowledged, not redelivered",
    );
}

/// The publish-failure diagnostic names the subscription, the reply channel, the reply type and
/// the broker error, so the retry is attributable from the logs alone.
#[tokio::test]
async fn a_failed_reply_publish_is_logged_with_its_reply_channel() {
    let broker = MemoryBroker::new();
    let mut input = broker.subscribe("orders");

    let handler = BatchPublishingHandler {
        def: Confirm::new("confirmations"),
        codec: JsonCodec,
        publisher: TypedPublisher::with_codec(
            HalfwayPublisher::new(broker.publisher(), 0),
            JsonCodec,
        ),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };

    publish_numbers(&broker, "orders", &[1]).await;
    let state = ();
    let delivery = Delivery::empty();
    let host = Tracked(TaskTracker::new());
    let headers = HeaderSet::new();
    let mut ctx = Context::new("orders", &headers, &state, (), &delivery);
    let batch = pull_batch(&mut input).await;

    let (events, guard) = log_capture::start();
    handled(&handler, batch, &mut Vec::new(), &mut ctx, &host).await;
    drop(guard);

    let failure = log_capture::find(&events, "batch reply publish failed; replies lost");
    assert_eq!(
        failure.get("subscription").map(String::as_str),
        Some("orders")
    );
    assert_eq!(
        failure.get("reply").map(String::as_str),
        Some("confirmations")
    );
    assert_eq!(failure.get("reply_type").map(String::as_str), Some("u32"));
    assert!(
        failure
            .get("error")
            .is_some_and(|e| e.contains("shut down")),
        "{failure:?}"
    );

    assert!(
        futures::FutureExt::now_or_never(pull_batch(&mut input)).is_none(),
        "the batch is acknowledged, not redelivered",
    );
}
