// Every fixture below sits behind the feature whose surface it exercises, so the imports they
// need follow them rather than the file.
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
#[cfg(feature = "json")]
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
#[cfg(feature = "json")]
use core::fmt;

#[cfg(feature = "json")]
use crate::PublishPolicy;
#[cfg(feature = "json")]
use crate::Publisher;
#[cfg(feature = "json")]
use crate::codec::Codec;

#[cfg(feature = "json")]
use core::convert::Infallible;
#[cfg(feature = "json")]
use std::sync::Mutex;

#[cfg(feature = "json")]
use ruststream_core::diag::{Logger as _, TracingLogger};
#[cfg(feature = "json")]
use tracing::field::{Field, Visit};
#[cfg(feature = "json")]
use tracing::subscriber::{self, DefaultGuard};
#[cfg(feature = "json")]
use tracing::{Event, Subscriber};

use super::*;
use crate::HeaderSet;
use crate::Settle;
#[cfg(feature = "json")]
use crate::Take;
#[cfg(feature = "json")]
use crate::{BytesMut, Lend, PayloadForm};
use ruststream_core::Places;

/// Fixtures the in-memory broker cannot express: a value the codec cannot encode, a
/// transactional publisher rigged to fail one step of the protocol, and a policy that
/// refuses to pair.
#[cfg(feature = "json")]
mod fixtures {
    use alloc::boxed::Box;
    use alloc::sync::Arc;
    use core::future::ready;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::collections::HashMap;

    use thiserror::Error;

    use crate::{Lend, OutgoingMessage, Publisher, TransactionalPublisher};
    use crate::{OwnedTransactions, PairError, PublishPolicy};
    use ruststream::memory::{ConnectedMemoryBroker, MemoryTransaction};
    use ruststream_core::{FromFramework, PublishMessageError, PublishOutcome};

    /// A value JSON cannot encode: an object key must be a string, and this map's are
    /// tuples. Encoding one is a real codec failure, not a stubbed one.
    pub(super) fn unencodable() -> HashMap<(u8, u8), u8> {
        HashMap::from([((1, 2), 3)])
    }

    /// The failure the rigged publisher reports.
    #[derive(Debug, Clone, Error)]
    #[error("the rigged publisher refused")]
    pub(super) struct RiggedError;

    /// A transactional publisher whose protocol steps fail on demand: the memory broker's
    /// transactions always succeed, so the batch path's error handling needs this.
    #[derive(Clone, Debug, Default)]
    pub(super) struct Rigged {
        pub(super) fail_begin: bool,
        pub(super) fail_commit: bool,
        pub(super) fail_abort: bool,
        pub(super) refusal: Option<RiggedError>,
        pub(super) published: Arc<AtomicUsize>,
        pub(super) aborted: Arc<AtomicUsize>,
    }

    impl Rigged {
        /// One protocol step, rigged or not.
        fn step(fail: bool) -> Result<(), RiggedError> {
            if fail { Err(RiggedError) } else { Ok(()) }
        }
    }

    impl Publisher for Rigged {
        type Payload = Lend;
        type Error = RiggedError;
        type Options = ();

        fn send<'msg>(
            &self,
            msg: OutgoingMessage<'msg, &'msg [u8]>,
            _options: Option<&Self::Options>,
            _by: FromFramework,
        ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Lend>> {
            self.published.fetch_add(1, Ordering::SeqCst);
            ready(self.refusal.as_ref().map_or(Ok(()), |error| {
                Err(PublishMessageError::with_message(error.clone(), msg))
            }))
        }
    }

    impl TransactionalPublisher for Rigged {
        fn begin_transaction(&self) -> impl Future<Output = Result<(), Self::Error>> {
            ready(Self::step(self.fail_begin))
        }

        fn commit(&self) -> impl Future<Output = Result<(), Self::Error>> {
            ready(Self::step(self.fail_commit))
        }

        fn abort(&self) -> impl Future<Output = Result<(), Self::Error>> {
            self.aborted.fetch_add(1, Ordering::SeqCst);
            ready(Self::step(self.fail_abort))
        }
    }

    // The publisher a broker hands out is opened per call; refusing to open one is how a
    // broker reports that the handle is unusable.
    impl OwnedTransactions for Rigged {
        type Transaction = MemoryTransaction;

        fn transaction(&self) -> impl Future<Output = Result<Self::Transaction, Self::Error>> {
            ready(Err(RiggedError))
        }
    }

    /// A policy that fails to pair, standing in for a broker whose publisher needs real work
    /// to come alive (a transactional producer initializing).
    pub(super) struct RefusePairing;

    impl PublishPolicy<ConnectedMemoryBroker> for RefusePairing {
        type Live = Rigged;

        fn pair(
            self,
            _connected: &ConnectedMemoryBroker,
        ) -> impl Future<Output = Result<Self::Live, PairError>> {
            ready(Err(PairError::from_boxed(Box::from(
                "the policy refused to pair",
            ))))
        }
    }
}

/// Collects the `tracing` messages emitted on this thread: a warning's field values are only
/// evaluated while a subscriber listens, so asserting on one needs a capture in place.
#[cfg(feature = "json")]
fn capture_events() -> (Arc<Mutex<Vec<String>>>, DefaultGuard) {
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt as _};

    struct Capture(Arc<Mutex<Vec<String>>>);

    impl<S: Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
            struct Grab(Vec<String>);
            impl Visit for Grab {
                fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
                    self.0.push(format!("{}={value:?}", field.name()));
                }
            }
            let mut grab = Grab(Vec::new());
            event.record(&mut grab);
            self.0.lock().unwrap().push(grab.0.join(" "));
        }
    }

    TracingLogger::select();
    let events = Arc::new(Mutex::new(Vec::new()));
    let guard =
        subscriber::set_default(tracing_subscriber::registry().with(Capture(Arc::clone(&events))));
    (events, guard)
}

// A cancelled commit leaves the broker transaction genuinely unsettled, so the scope's
// drop warning must still fire (needs a tracing subscriber, hence the `logging` gate; the
// stub's pending commit is the cancellation window the single-poll memory broker lacks).
#[cfg(feature = "json")]
#[tokio::test]
async fn cancelled_commit_keeps_the_unsettled_drop_warning() {
    use core::future::{pending, ready};

    use crate::{FromFramework, Lend, OutgoingMessage, Publisher, TransactionalPublisher};
    use ruststream_core::PublishOutcome;

    #[derive(Clone)]
    struct PendingCommit;

    impl Publisher for PendingCommit {
        type Payload = Lend;
        type Error = Infallible;
        type Options = ();

        fn send<'msg>(
            &self,
            _msg: OutgoingMessage<'msg, &'msg [u8]>,
            _options: Option<&Self::Options>,
            _by: FromFramework,
        ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Lend>> {
            ready(Ok(()))
        }
    }

    impl TransactionalPublisher for PendingCommit {
        fn begin_transaction(&self) -> impl Future<Output = Result<(), Self::Error>> {
            ready(Ok(()))
        }

        async fn commit(&self) -> Result<(), Self::Error> {
            pending().await
        }

        fn abort(&self) -> impl Future<Output = Result<(), Self::Error>> {
            ready(Ok(()))
        }
    }

    let (events, guard) = capture_events();

    let scope = PendingCommit.begin().await.expect("begin failed");
    {
        let mut commit = core::pin::pin!(scope.commit());
        assert!(
            futures::poll!(commit.as_mut()).is_pending(),
            "the stub commit must hold the cancellation window open",
        );
    }
    drop(guard);

    let warned = {
        let captured = events.lock().unwrap();
        captured
            .iter()
            .any(|message| message.contains("transaction scope dropped without commit"))
    };
    assert!(
        warned,
        "a commit cancelled mid-flight leaves the broker transaction unsettled and must \
             keep the drop warning",
    );
}

#[cfg(feature = "json")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dyn_stack_walks_its_layers_then_the_static_tail() {
    use core::sync::atomic::{AtomicUsize, Ordering};

    use futures::StreamExt;

    use crate::codec::JsonCodec;
    use crate::{IncomingMessage, Subscriber};
    use ruststream::memory::MemoryBroker;

    /// Adds its weight on every pass, proving order and that each layer ran exactly once.
    struct Mark(Arc<AtomicUsize>, usize);
    impl PublishDynLayer for Mark {
        fn on_publish<'a>(
            &'a self,
            out: &'a mut Outgoing<'_>,
            next: PublishDynNext<'a>,
        ) -> PublishFut<'a> {
            self.0.fetch_add(self.1, Ordering::SeqCst);
            next.run(out)
        }
    }

    let hits = Arc::new(AtomicUsize::new(0));
    let layers: [Arc<dyn PublishDynLayer>; 2] = [
        Arc::new(Mark(Arc::clone(&hits), 1)),
        Arc::new(Mark(Arc::clone(&hits), 10)),
    ];
    let stack = PublishDynStack::new(layers);
    assert!(format!("{stack:?}").contains("middleware"));
    let pipeline = PublishStack::new(stack.clone(), PublishIdentity);

    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("dyn");
    let publisher = TypedPublisher::with_codec(broker.publisher(), JsonCodec);
    let headers = HeaderSet::new();
    let cx = PublishContext::new("dyn", &headers, &());
    publisher
        .publish(
            "dyn",
            &5_u32,
            &pipeline,
            &cx,
            <Take as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect("publish through the dynamic stack failed");

    assert_eq!(hits.load(Ordering::SeqCst), 11, "each layer must run once");
    let mut stream = core::pin::pin!(subscriber.stream());
    let msg = stream
        .next()
        .await
        .expect("delivery missing")
        .expect("memory subscriber never errors");
    assert_eq!(msg.payload(), b"5", "the static tail must still send");
    msg.ack().await.expect("ack failed");
}

/// Both cursors report where in the chain a middleware sits: the static one is opaque, the
/// dynamic one counts the middleware still ahead of it.
#[cfg(feature = "json")]
#[tokio::test]
async fn the_pipeline_cursors_render_their_position() {
    use std::sync::Mutex;

    use crate::codec::JsonCodec;
    use ruststream::memory::MemoryBroker;

    /// Records how the cursor it is handed renders, then continues the chain.
    struct Record(Arc<Mutex<Vec<String>>>);

    impl PublishLayer for Record {
        fn on_publish<'a, N: PublishPipeline, P: Publisher>(
            &'a self,
            out: &'a mut Outgoing<'_>,
            next: PublishNext<'a, N, P>,
        ) -> impl Future<Output = Result<(), BoxError>> + Send + 'a {
            self.0.lock().unwrap().push(format!("{next:?}"));
            next.run(out)
        }
    }

    impl PublishDynLayer for Record {
        fn on_publish<'a>(
            &'a self,
            out: &'a mut Outgoing<'_>,
            next: PublishDynNext<'a>,
        ) -> PublishFut<'a> {
            self.0.lock().unwrap().push(format!("{next:?}"));
            next.run(out)
        }
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let layers: [Arc<dyn PublishDynLayer>; 2] = [
        Arc::new(Record(Arc::clone(&seen))),
        Arc::new(Record(Arc::clone(&seen))),
    ];
    let dynamic = PublishDynStack::new(layers);
    let pipeline = PublishStack::new(
        Record(Arc::clone(&seen)),
        PublishStack::new(dynamic, PublishIdentity),
    );

    let broker = MemoryBroker::new();
    let publisher = TypedPublisher::with_codec(broker.publisher(), JsonCodec);
    let headers = HeaderSet::new();
    let cx = PublishContext::new("cursors", &headers, &());
    publisher
        .publish(
            "cursors",
            &1_u32,
            &pipeline,
            &cx,
            <Take as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect("publish through the recorded pipeline failed");

    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen.len(),
        3,
        "every middleware must see a cursor: {seen:?}"
    );
    let (static_cursor, first_dynamic, last_dynamic) = (&seen[0], &seen[1], &seen[2]);
    assert!(
        static_cursor.starts_with("PublishNext"),
        "the static cursor names itself: {static_cursor}",
    );
    assert!(
        first_dynamic.contains("remaining: 1"),
        "the first dynamic middleware still has one ahead of it: {first_dynamic}",
    );
    assert!(
        last_dynamic.contains("remaining: 0"),
        "the last dynamic middleware hands back to the static tail: {last_dynamic}",
    );
}

/// The view a static transform gets: the delivery's channel and headers, plus a Debug form
/// naming the channel (what a user sees when they log the context).
#[test]
fn publish_context_reads_the_originating_delivery() {
    let mut headers = HeaderSet::new();
    headers.insert("correlation-id", "abc");
    let cx = PublishContext::new("orders.created", &headers, &());

    assert_eq!(cx.name(), "orders.created");
    assert_eq!(cx.headers().get_str("correlation-id"), Some("abc"));
    assert!(
        format!("{cx:?}").contains("orders.created"),
        "the delivery channel is what identifies the context in a log line",
    );
}

/// A codec failure is reported by the publish paths instead of reaching the broker, on both
/// the single-message and the batch reply route.
#[cfg(feature = "json")]
#[tokio::test]
async fn an_unencodable_reply_stops_both_reply_paths() {
    use fixtures::unencodable;
    use futures::StreamExt;

    use crate::Subscriber;
    use crate::codec::JsonCodec;
    use ruststream::memory::MemoryBroker;

    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("out");
    let publisher = TypedPublisher::with_codec(broker.publisher(), JsonCodec);
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());

    let single = publisher
        .publish(
            "out",
            &unencodable(),
            &PublishIdentity,
            &cx,
            <Take as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect_err("the codec cannot encode this reply");
    assert!(
        single.to_string().contains("encode failed"),
        "the codec error must reach the caller: {single}",
    );

    let batched = publisher
        .publish_batch(
            "out",
            &[unencodable(), unencodable()],
            &PublishIdentity,
            &cx,
            <Take as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect_err("the batch path encodes per reply");
    assert!(
        batched.to_string().contains("encode failed"),
        "the codec error must reach the caller: {batched}",
    );

    let mut stream = core::pin::pin!(subscriber.stream());
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "nothing may reach the broker when encoding fails",
    );
}

/// A plain typed publisher sends the batch's replies one by one, and exposes the codec the
/// batch mounts reuse for decoding.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_plain_wiring_publishes_each_reply_and_names_its_codec() {
    use futures::StreamExt;

    use crate::codec::JsonCodec;
    use crate::{IncomingMessage, Subscriber};
    use ruststream::memory::MemoryBroker;

    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("out");
    let publisher = TypedPublisher::with_codec(broker.publisher(), JsonCodec);
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());

    publisher
        .publish_batch(
            "out",
            &[1_u32, 2, 3],
            &PublishIdentity,
            &cx,
            <Take as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect("publishing a batch of replies failed");

    let mut stream = core::pin::pin!(subscriber.stream());
    let mut sent = Vec::new();
    for _ in 0..3 {
        let msg = stream
            .next()
            .await
            .expect("delivery missing")
            .expect("memory subscriber never errors");
        sent.push(msg.payload().to_vec());
        msg.ack().await.expect("ack failed");
    }
    assert_eq!(
        sent,
        vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec()],
        "each reply is published independently, in order",
    );

    let decoded: u32 = ReplyPublisher::<()>::reply_codec(&publisher)
        .decode(b"7")
        .expect("the reply codec decodes what it encodes");
    assert_eq!(decoded, 7);
}

/// The transactional sink reports the same reply codec as the stack it wraps: the batch mounts
/// read it off either shape.
#[cfg(feature = "json")]
#[test]
fn the_transactional_sink_reports_the_reply_codec() {
    use crate::codec::{Codec, JsonCodec};
    use ruststream::memory::MemoryBroker;

    let broker = MemoryBroker::new();
    let sink = Transactional::live(TypedPublisher::with_codec(broker.publisher(), JsonCodec));

    let decoded: u32 = ReplyPublisher::<()>::reply_codec(&sink)
        .decode(b"7")
        .expect("decode through the reply codec");
    assert_eq!(decoded, 7);
}

/// The live sinks hide their leaf and codec from Debug: a publisher is not a data type,
/// and its connection must not print.
#[cfg(feature = "json")]
#[test]
fn the_live_sinks_render_without_their_leaf() {
    use crate::codec::JsonCodec;
    use ruststream::memory::MemoryPublish;

    let typed = TypedPublisher::with_codec(MemoryPublish, JsonCodec);
    assert_eq!(format!("{typed:?}"), "TypedPublisher { .. }");
    assert_eq!(
        format!("{:?}", Transactional::live(typed)),
        "Transactional { .. }",
    );
}

/// The scope a bare publisher opens holds its publishes back until the commit.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_publisher_scope_holds_its_publishes_until_the_commit() {
    use futures::StreamExt;

    use crate::{IncomingMessage, Subscriber};
    use ruststream::memory::MemoryBroker;

    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("scoped");
    let publisher = broker.publisher();

    let mut scope = publisher.begin().await.expect("begin failed");
    scope
        .publish("scoped", &4_u32)
        .await
        .expect("publishing inside the scope failed");
    assert!(
        format!("{scope:?}").contains("open: true"),
        "an unsettled scope reports itself open",
    );

    let mut stream = core::pin::pin!(subscriber.stream());
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "a scoped publish stays invisible until the commit",
    );
    scope.commit().await.expect("commit failed");

    let msg = stream
        .next()
        .await
        .expect("delivery missing")
        .expect("memory subscriber never errors");
    assert_eq!(msg.payload(), b"4");
    msg.ack().await.expect("ack failed");
}

/// A broker that refuses to open the transaction fails the batch before any reply is sent.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_refused_begin_fails_the_batch_before_the_first_reply() {
    use core::sync::atomic::Ordering;

    use fixtures::Rigged;

    use crate::codec::JsonCodec;

    let wiring = Transactional::live(TypedPublisher::with_codec(
        Rigged {
            fail_begin: true,
            ..Rigged::default()
        },
        JsonCodec,
    ));
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());

    let err = wiring
        .publish_batch(
            "out",
            &[1_u32, 2],
            &PublishIdentity,
            &cx,
            <Lend as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect_err("a refused begin fails the batch");
    assert!(err.to_string().contains("rigged"), "reported: {err}");
    assert_eq!(
        wiring.inner.publisher.published.load(Ordering::SeqCst),
        0,
        "no reply may be sent without an open transaction",
    );
}

/// A reply that cannot be produced aborts the whole batch, so no half-published batch stays
/// visible.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_failed_reply_aborts_the_whole_batch() {
    use core::sync::atomic::Ordering;

    use fixtures::{Rigged, unencodable};

    use crate::codec::JsonCodec;

    let wiring = Transactional::live(TypedPublisher::with_codec(Rigged::default(), JsonCodec));
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());

    let err = wiring
        .publish_batch(
            "out",
            &[unencodable(), unencodable()],
            &PublishIdentity,
            &cx,
            <Lend as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect_err("a reply that cannot be encoded fails the batch");

    assert!(
        err.to_string().contains("encode failed"),
        "the caller acts on the failure that broke the batch: {err}",
    );
    assert_eq!(
        wiring.inner.publisher.aborted.load(Ordering::SeqCst),
        1,
        "the open transaction must be aborted exactly once",
    );
}

/// When the abort itself fails, the original error still travels and the abort failure is
/// only logged: the caller acts on the failure that broke the batch.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_failed_abort_is_logged_rather_than_propagated() {
    use core::sync::atomic::Ordering;

    use fixtures::{Rigged, unencodable};

    use crate::codec::JsonCodec;

    let (events, guard) = capture_events();

    let wiring = Transactional::live(TypedPublisher::with_codec(
        Rigged {
            fail_abort: true,
            ..Rigged::default()
        },
        JsonCodec,
    ));
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());

    let err = wiring
        .publish_batch(
            "out",
            &[unencodable()],
            &PublishIdentity,
            &cx,
            <Lend as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect_err("a reply that cannot be encoded fails the batch");
    drop(guard);

    assert!(
        err.to_string().contains("encode failed"),
        "the caller acts on the original failure, not on the abort: {err}",
    );
    assert_eq!(
        wiring.inner.publisher.aborted.load(Ordering::SeqCst),
        1,
        "the open transaction must be aborted exactly once",
    );
    let warned = {
        let captured = events.lock().unwrap();
        captured
            .iter()
            .any(|event| event.contains("transaction abort failed"))
    };
    assert!(warned, "a failed abort is logged, never propagated");
}

/// A commit the broker rejects fails the batch, so the incoming batch is retried rather
/// than acked over half-published replies.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_refused_commit_fails_the_batch() {
    use core::sync::atomic::Ordering;

    use fixtures::Rigged;

    use crate::codec::JsonCodec;

    let wiring = Transactional::live(TypedPublisher::with_codec(
        Rigged {
            fail_commit: true,
            ..Rigged::default()
        },
        JsonCodec,
    ));
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());

    let err = wiring
        .publish_batch(
            "out",
            &[1_u32, 2],
            &PublishIdentity,
            &cx,
            <Lend as PayloadForm>::encode_slot(&mut BytesMut::new()),
            Places::none(),
        )
        .await
        .expect_err("a refused commit fails the batch");
    assert!(err.to_string().contains("rigged"), "reported: {err}");
    assert_eq!(
        wiring.inner.publisher.published.load(Ordering::SeqCst),
        2,
        "the replies were sent; only the commit failed",
    );
    assert_eq!(
        wiring.inner.publisher.aborted.load(Ordering::SeqCst),
        0,
        "a failed commit closes the transaction, so there is nothing to abort",
    );
}

/// The scope's publish surfaces the encode failure as its own variant, and does not settle:
/// the caller still chooses between a retry and an abort.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_scoped_publish_reports_an_encode_failure_without_settling() {
    use fixtures::{Rigged, unencodable};

    let publisher = Rigged::default();
    let mut scope = publisher.begin().await.expect("begin failed");

    let err = scope
        .publish("out", &unencodable())
        .await
        .expect_err("the codec cannot encode this value");
    assert!(
        matches!(err, TransactionPublishError::Encode(_)),
        "the encode arm must be distinguishable from a broker rejection: {err:?}",
    );
    assert_eq!(
        err.to_string(),
        "failed to encode the value for a transactional publish",
    );
    scope.abort().await.expect("abort failed");
}

/// A message the transaction refuses comes back inside the error, with the bytes that were
/// encoded for it.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_scoped_publish_returns_the_message_the_transaction_refused() {
    use fixtures::{Rigged, RiggedError};

    let publisher = Rigged {
        refusal: Some(RiggedError),
        ..Rigged::default()
    };
    let mut scope = publisher.begin().await.expect("begin failed");

    let err = scope
        .publish("out", &3_u32)
        .await
        .expect_err("the transaction refuses the message");

    let TransactionPublishError::Publish { message, .. } = err else {
        panic!("a broker rejection is the publish arm");
    };
    let message = message.expect("the transaction gave the message back");
    assert_eq!(message.destination(), "out");
    assert_eq!(message.payload().map(AsRef::as_ref), Some(&b"3"[..]));
    scope.abort().await.expect("abort failed");
}

/// A raw bytes publish the sink refuses returns the bytes the caller passed.
#[tokio::test]
async fn a_refused_raw_publish_returns_the_bytes() {
    use fixtures::{Rigged, RiggedError};

    let publisher = Rigged {
        refusal: Some(RiggedError),
        ..Rigged::default()
    };

    let err = raw_of(&publisher, b"raw bytes")
        .to("unit.raw")
        .publish()
        .await
        .expect_err("the sink refuses the message");

    let unsent = err.unsent().expect("the sink gave the message back");
    assert_eq!(unsent.destination(), "unit.raw");
    assert_eq!(unsent.payload().map(AsRef::as_ref), Some(&b"raw bytes"[..]));
}

/// An owned transaction encodes with the publisher's codec, keeps its buffer private, and
/// discards it on abort.
#[cfg(feature = "json")]
#[tokio::test]
async fn an_owned_transaction_encodes_and_discards_on_abort() {
    use fixtures::unencodable;
    use futures::StreamExt;

    use crate::Subscriber;
    use ruststream::memory::MemoryBroker;

    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("owned");
    let publisher = broker.publisher();

    let mut txn = publisher.owned_transaction().await.expect("open failed");
    assert_eq!(format!("{txn:?}"), "TypedTransaction { .. }");
    txn.publish("owned", &3_u32).await.expect("publish failed");
    txn.abort().await.expect("abort failed");

    let mut stream = core::pin::pin!(subscriber.stream());
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "an aborted buffer never reaches the bus",
    );

    let mut txn = publisher.owned_transaction().await.expect("open failed");
    let err = txn
        .publish("owned", &unencodable())
        .await
        .expect_err("the codec cannot encode this value");
    assert!(
        matches!(err, TransactionPublishError::Encode(_)),
        "the encode arm must be distinguishable from a broker rejection: {err:?}",
    );
    txn.abort().await.expect("abort failed");
}

/// A policy that fails to pair fails the whole wiring stack: neither shape hands out a
/// half-built publisher, and the error travels to the startup that asked for it.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_refused_pairing_fails_the_whole_wiring() {
    use fixtures::RefusePairing;

    use crate::Broker;
    use crate::codec::JsonCodec;
    use ruststream::memory::MemoryBroker;

    let connected = MemoryBroker::new().connect().await.expect("connect failed");

    let plain = ReplyWiring::new(RefusePairing)
        .name_codec(JsonCodec)
        .pair(&connected)
        .await
        .expect_err("the policy refuses to pair");
    assert!(
        plain.to_string().contains("refused to pair"),
        "the policy's reason must survive the stack: {plain}",
    );

    let transactional = ReplyWiring::new(RefusePairing)
        .name_codec(JsonCodec)
        .into_transactional()
        .pair(&connected)
        .await
        .expect_err("the policy refuses to pair");
    assert!(
        transactional.to_string().contains("refused to pair"),
        "the transactional wrapper must not swallow it: {transactional}",
    );
}

/// A broker that refuses to open the handle's transaction surfaces its error from `begin`,
/// so no scope exists over a transaction the broker does not have.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_refused_begin_reports_the_publisher_error() {
    use fixtures::Rigged;

    let err = Rigged {
        fail_begin: true,
        ..Rigged::default()
    }
    .begin()
    .await
    .expect_err("the publisher refuses to begin");
    assert_eq!(err.to_string(), "the rigged publisher refused");
}

/// Likewise for the owned kind: a refused open is reported, not papered over with an empty
/// buffer that would silently drop everything published into it.
#[cfg(feature = "json")]
#[tokio::test]
async fn a_refused_owned_transaction_reports_the_publisher_error() {
    use fixtures::Rigged;

    let err = Rigged::default()
        .owned_transaction()
        .await
        .expect_err("the publisher refuses to open a transaction");
    assert_eq!(err.to_string(), "the rigged publisher refused");
}

/// The broker's per-message settings travel the builder untouched: the position starts empty,
/// and the sink is handed exactly what the steps left there - nothing at all when none ran.
#[tokio::test]
async fn the_options_position_starts_empty_and_reaches_the_sink() {
    use core::convert::Infallible;
    use core::future::ready;
    use std::sync::Mutex;

    use crate::{FromFramework, Lend, OutgoingMessage, Publisher};
    use ruststream_core::PublishOutcome;

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    struct Settings {
        priority: u8,
    }

    /// Records the settings of every message it is handed, which is the whole subject here.
    #[derive(Clone, Default)]
    struct Recording(Arc<Mutex<Vec<Option<Settings>>>>);

    impl Publisher for Recording {
        type Payload = Lend;
        type Error = Infallible;
        type Options = Settings;

        fn send<'msg>(
            &self,
            _msg: OutgoingMessage<'msg, &'msg [u8]>,
            options: Option<&Settings>,
            _by: FromFramework,
        ) -> impl Future<Output = PublishOutcome<'msg, Infallible, Lend>> {
            self.0
                .lock()
                .expect("the recording publisher's mutex is poisoned")
                .push(options.copied());
            ready(Ok(()))
        }
    }

    let publisher = Recording::default();

    let mut stepped = raw_of(&publisher, b"stepped");
    assert!(
        stepped.options_mut().is_none(),
        "a fresh publish carries no settings until a step fills them in",
    );
    *stepped.options_mut() = Some(Settings { priority: 7 });
    stepped
        .to("unit.options")
        .publish()
        .await
        .expect("the recording publisher never refuses");

    raw_of(&publisher, b"plain")
        .to("unit.options")
        .publish()
        .await
        .expect("the recording publisher never refuses");

    let recorded = publisher
        .0
        .lock()
        .expect("the recording publisher's mutex is poisoned")
        .clone();
    assert_eq!(recorded, [Some(Settings { priority: 7 }), None]);
}

/// Batches of a pool publish their replies through one transactional handle, and a broker's
/// producer has one open transaction at a time: the second batch waits for the first to commit
/// instead of failing its begin.
#[cfg(feature = "json")]
#[tokio::test]
async fn concurrent_batches_take_the_transaction_in_turn() {
    use core::future::ready;
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use crate::codec::JsonCodec;
    use thiserror::Error;
    use tokio::task::yield_now;

    use crate::{FromFramework, Lend, OutgoingMessage, Publisher, TransactionalPublisher};
    use ruststream_core::PublishOutcome;

    #[derive(Debug, Error)]
    #[error("a transaction is already open")]
    struct Busy;

    #[derive(Clone, Default)]
    struct OneAtATime {
        open: Arc<AtomicBool>,
        committed: Arc<AtomicUsize>,
    }

    impl Publisher for OneAtATime {
        type Payload = Lend;
        type Error = Busy;
        type Options = ();

        fn send<'msg>(
            &self,
            _msg: OutgoingMessage<'msg, &'msg [u8]>,
            _options: Option<&Self::Options>,
            _by: FromFramework,
        ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Lend>> {
            ready(Ok(()))
        }
    }

    impl TransactionalPublisher for OneAtATime {
        async fn begin_transaction(&self) -> Result<(), Self::Error> {
            if self.open.swap(true, Ordering::SeqCst) {
                return Err(Busy);
            }
            // The window a pool's other batch gets: this one is open and has not committed.
            yield_now().await;
            Ok(())
        }

        fn commit(&self) -> impl Future<Output = Result<(), Self::Error>> {
            self.open.store(false, Ordering::SeqCst);
            self.committed.fetch_add(1, Ordering::SeqCst);
            ready(Ok(()))
        }

        fn abort(&self) -> impl Future<Output = Result<(), Self::Error>> {
            self.open.store(false, Ordering::SeqCst);
            ready(Ok(()))
        }
    }

    let wiring = Transactional::live(TypedPublisher::with_codec(OneAtATime::default(), JsonCodec));
    let headers = HeaderSet::new();
    let cx = PublishContext::new("in", &headers, &());
    let (mut first, mut second) = (BytesMut::new(), BytesMut::new());

    let (first, second) = futures::join!(
        wiring.publish_batch(
            "out",
            &[1_u32],
            &PublishIdentity,
            &cx,
            <Lend as PayloadForm>::encode_slot(&mut first),
            Places::none(),
        ),
        wiring.publish_batch(
            "out",
            &[2_u32],
            &PublishIdentity,
            &cx,
            <Lend as PayloadForm>::encode_slot(&mut second),
            Places::none(),
        ),
    );

    first.expect("the first batch commits");
    second.expect("the second batch waits for its turn");
    assert_eq!(wiring.inner.publisher.committed.load(Ordering::SeqCst), 2);
}
