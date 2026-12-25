//! [`BrokerHandle`], the per-broker handle of a [`TestApp`](super::TestApp): where a test's input enters a broker,
//! and where the assertions on that broker's handlers and publishes start.

use std::any::Any;
use std::fmt;

// The helpers that ENCODE stay gated on a codec feature, like the codec itself; the typed
// builder entry points do not, because the value's own wire decides whether a codec is needed.
use ruststream_core::OutgoingDestination;
use ruststream_core::{Lend, OutgoingMessage, PlaceRoom, PublishMessageError, RawMessage};
use ruststream_runtime::BoxError;
#[cfg(ruststream_default_codec)]
use ruststream_runtime::codec::{Codec, DefaultCodec};
use ruststream_runtime::message_of;
use ruststream_runtime::{HeadersUnset, MessageBody, PublishBuilder, PublishSink, UnnamedCodec};
use ruststream_runtime::{SinkOutcome, SinkRefusal};
use ruststream_runtime_tokio::{Quiescence, Shutdown};
use send_wrapper::SendWrapper;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::task::block_in_place;

use ruststream_runtime::testing::Coordinator;
use ruststream_runtime::testing::PublishTarget;
use ruststream_runtime::testing::{
    LivePublish, PublishedAssertions, SubscriberAssertions, TestError, TestableBroker,
};
use ruststream_runtime::testing::{attribute, split_record};

use super::harness::{BrokerEntry, Mode};

/// A handle to one broker in a [`TestApp`](super::TestApp): inject input and assert on its handlers and publishes.
pub struct BrokerHandle<'a> {
    pub(super) harness: Harness<'a>,
    pub(super) scope_id: usize,
    pub(super) transport: Transport<'a>,
    pub(super) label: String,
}

/// What a handle and its injection sink borrow from the harness.
#[derive(Clone, Copy)]
pub(super) struct Harness<'a> {
    pub(super) coordinator: &'a Coordinator,
    pub(super) shutdown: &'a Shutdown,
    pub(super) mode: &'a Mode,
    pub(super) brokers: &'a [BrokerEntry],
    pub(super) quiescence: &'a Quiescence,
}

/// Where a handle's injections go.
#[derive(Clone, Copy)]
pub(super) enum Transport<'a> {
    /// The broker's in-process transport, which takes an injection synchronously.
    InProcess(&'a dyn TestableBroker),
    /// The live connected broker, and how a test's input is published onto it: `None` for an
    /// untyped handle onto a broker type no crate registered.
    Live {
        connected: &'a (dyn Any + Send + Sync),
        publish: Option<LivePublish>,
    },
}

impl fmt::Debug for BrokerHandle<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerHandle")
            .field("broker", &self.label)
            .finish_non_exhaustive()
    }
}

/// The publish builder's sink for the harness.
///
/// It injects the message onto a broker's in-process transport the way an external producer
/// would, then drives the resulting reaction to a standstill before the publish returns.
///
/// Produced by the `message(..)` entry point of [`TestApp`](super::TestApp) and [`BrokerHandle`], so a test
/// injects through the same positions - destination, typed headers, codec - that the service
/// itself publishes through. You never name this type.
pub struct InjectSink<'a>(pub(super) Target<'a>);

/// What an [`InjectSink`] sends into: a resolved broker, or none because the unscoped entry
/// point had more than one to choose from.
///
/// The unscoped `message(..)` exists whatever the app registered, so the ambiguity rides here
/// and surfaces from the publish.
pub(super) enum Target<'a> {
    Broker {
        harness: Harness<'a>,
        scope_id: usize,
        transport: Transport<'a>,
        label: String,
    },
    Ambiguous,
}

impl fmt::Debug for InjectSink<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InjectSink").finish_non_exhaustive()
    }
}

/// Awaits a live publish whose future the contract does not ask to be `Send`.
///
/// On a multi-thread runtime the task may resume on another worker, which a future that is not
/// `Send` cannot survive, so the publish runs to completion on the worker that starts it, with
/// the runtime handing that worker's other tasks to a new one meanwhile. A single-thread runtime
/// never moves the task, so the future is awaited in place and `SendWrapper` only vouches for
/// that.
async fn publish_live(
    publish: LivePublish,
    connected: &(dyn Any + Send + Sync),
    msg: OutgoingMessage<'_>,
) -> Result<(), BoxError> {
    let runtime = Handle::current();
    if runtime.runtime_flavor() == RuntimeFlavor::MultiThread {
        return block_in_place(|| runtime.block_on(publish(connected, msg)));
    }
    SendWrapper::new(publish(connected, msg)).await
}

impl PublishSink for InjectSink<'_> {
    // An injection is handed to the in-process transport by reference, which stores what it
    // keeps: see `TestableBroker::inject`.
    type Payload = Lend;
    type Error = TestError;
    // An injection stands in for an external producer, which reaches no broker's options type.
    type Options = ();
    // An injection the harness refuses hands the message back from a place of the publish's own.
    type OwnPlaces = PlaceRoom<1>;

    async fn send<'p, 'msg>(
        &'p mut self,
        msg: OutgoingMessage<'msg, &'msg [u8]>,
        _options: Option<&Self::Options>,
        own: &'p PlaceRoom<1>,
    ) -> SinkOutcome<'p, Self::Error> {
        let Target::Broker {
            harness,
            scope_id,
            transport,
            label,
        } = &self.0
        else {
            return Err(SinkRefusal::returned::<Lend>(
                PublishMessageError::with_message(TestError::Ambiguous, msg),
                own.places(),
            ));
        };
        if harness.shutdown.is_cancelled() {
            return Err(SinkRefusal::returned::<Lend>(
                PublishMessageError::with_message(TestError::ShutDown, msg),
                own.places(),
            ));
        }
        // The test's own publish is part of the record: in process it is what tells a message
        // the test put on a destination from a runtime publish the broker has since evicted;
        // live it is part of what `published` reads and of what a settle waits for the
        // subscriptions to handle, once the broker took it.
        let recorded = RawMessage::new(msg.name().to_owned(), msg.payload().to_vec())
            .with_headers(msg.headers().clone());
        let started = harness.coordinator.test_publish_started();
        match transport {
            Transport::InProcess(testable) => testable.inject(msg),
            Transport::Live { connected, publish } => {
                let publish = publish.ok_or_else(|| TestError::NoTransport(label.clone()))?;
                publish_live(publish, *connected, msg)
                    .await
                    .map_err(|err| TestError::Publish {
                        broker: label.clone(),
                        source: err,
                    })?;
            }
        }
        harness
            .coordinator
            .record_published(*scope_id, recorded, started)
            .run()
            .await;
        harness
            .mode
            .settle(harness.coordinator, harness.brokers, harness.quiescence)
            .await
            .map_err(Into::into)
    }
}

impl<'a> BrokerHandle<'a> {
    /// Starts a typed injection of a `#[derive(Outgoing)]` value onto this broker, encoded with
    /// [`DefaultCodec`](ruststream_runtime::codec::DefaultCodec) unless the call names one with
    /// `with_codec(..)`: `handle.message(&order).to("orders").publish().await?`.
    ///
    /// The same builder the service publishes through, sending onto the in-process transport as
    /// an external producer would; awaiting the publish drives the resulting reaction to a
    /// standstill, so the assertions that follow see a settled service.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::runtime::{AppInfo, HandlerOutcome, RustStream};
    /// use ruststream::testing::TestApp;
    /// use ruststream::{Outgoing, subscriber};
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Outgoing, Serialize, Deserialize)]
    /// #[outgoing(name = "orders")]
    /// struct Order {
    ///     id: u32,
    /// }
    ///
    /// #[subscriber("orders")]
    /// async fn handle(order: &Order) -> HandlerOutcome {
    ///     let _ = order.id;
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
    ///     .with_broker(MemoryBroker::new(), |b| b.include(handle));
    /// let tb = TestApp::start(app).await?;
    ///
    /// tb.broker::<MemoryBroker>()
    ///     .message(&Order { id: 7 })
    ///     .publish()
    ///     .await?;
    /// tb.broker::<MemoryBroker>()
    ///     .subscriber("orders")
    ///     .assert_called_once();
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "json"))]
    /// # fn main() {}
    /// ```
    pub fn message<'v, T>(
        &self,
        value: &'v T,
    ) -> PublishBuilder<InjectSink<'a>, MessageBody<'v, T>, UnnamedCodec, HeadersUnset, T::Form>
    where
        T: OutgoingDestination,
    {
        // The harness carries no codec of its own, so the position stays unnamed - the same
        // bottom of the ladder a bare publisher uses.
        message_of(self.sink(), value, UnnamedCodec::new())
    }

    /// This handle's transport as a publish sink. It borrows the app, not the handle, so a
    /// builder started on a temporary handle outlives it.
    pub(super) fn sink(&self) -> InjectSink<'a> {
        InjectSink(Target::Broker {
            harness: self.harness,
            scope_id: self.scope_id,
            transport: self.transport,
            label: self.label.clone(),
        })
    }
}

impl BrokerHandle<'_> {
    /// Publishes `value` (encoded with [`DefaultCodec`](ruststream_runtime::codec::DefaultCodec)) to `name`, then
    /// drives the resulting reaction to a standstill before returning.
    ///
    /// Use it for a `Serialize` type the test does not own: [`message`](Self::message) reads the
    /// destination form off the value's type through [`OutgoingDestination`], which the orphan
    /// rule keeps a foreign type from declaring. Inject an owned type through the builder.
    ///
    /// # Errors
    ///
    /// Returns [`TestError::ShutDown`] if the service has been torn down, [`TestError::Encode`]
    /// if the value does not encode, [`TestError::Publish`] if a live broker refuses the message,
    /// or [`TestError::NotQuiescent`] / [`TestError::KeptRunning`] / [`TestError::NotSettled`] if the
    /// reaction does not settle.
    #[cfg(ruststream_default_codec)]
    pub async fn publish<T: serde::Serialize + Sync>(
        &self,
        name: &str,
        value: &T,
    ) -> Result<(), TestError> {
        let bytes = DefaultCodec::default()
            .encode(value)
            .map_err(|err| TestError::Encode(err.to_string()))?;
        let own = PlaceRoom::<1>::new();
        self.sink()
            .send(OutgoingMessage::new(name, &bytes), None, &own)
            .await
            .map_err(SinkRefusal::into_error)
    }

    /// Like [`publish`](Self::publish), but with headers on the delivery: `headers` is a typed
    /// contract serialized into the header map (see
    /// [`HeaderMap::insert_typed`](ruststream_core::HeaderMap::insert_typed)) - the input a
    /// [`Headers`](ruststream_runtime::Headers) handler parses.
    ///
    /// Same reach as [`publish`](Self::publish): the builder's
    /// `message(&value).with_headers(&meta)` needs the value's type to declare a destination.
    ///
    /// # Errors
    ///
    /// Returns [`TestError::Encode`] if the value or the headers do not encode, plus the errors
    /// [`publish`](Self::publish) reports.
    #[cfg(ruststream_default_codec)]
    pub async fn publish_with_headers<T, H>(
        &self,
        name: &str,
        value: &T,
        headers: &H,
    ) -> Result<(), TestError>
    where
        T: serde::Serialize + Sync,
        H: serde::Serialize + Sync,
    {
        let bytes = DefaultCodec::default()
            .encode(value)
            .map_err(|err| TestError::Encode(err.to_string()))?;
        let msg = OutgoingMessage::new(name, &bytes)
            .with_typed_headers(headers)
            .map_err(|err| TestError::Encode(err.to_string()))?;
        let own = PlaceRoom::<1>::new();
        self.sink()
            .send(msg, None, &own)
            .await
            .map_err(SinkRefusal::into_error)
    }

    /// Asserts on what the handler subscribed to `name` received and how it settled.
    #[must_use]
    pub fn subscriber(&self, name: &str) -> SubscriberAssertions<'_> {
        SubscriberAssertions::new(self.harness.coordinator, self.scope_id, name.to_owned())
    }

    /// Asserts on what was published to `name` on this broker.
    ///
    /// In process it reads the broker's own publish log: everything the transport took, or the
    /// newest part of it where the broker bounds its log. Live the broker's log is out of reach, so it reads the harness's record: the test's
    /// own publishes onto this broker, and every message a publisher the runtime paired against
    /// this broker handed it, as the framework handed it over. That covers replies, `Out` slot
    /// publishes and requests, retry copies and dead letters, and a `Bound` token's publishes
    /// through any of them. A publisher the service uses itself, an `after_startup` hook's
    /// included, is outside the record.
    ///
    /// The record is the message before the broker's own publisher sees it: a setting that
    /// publisher turns into a header or a destination prefix is not in it, and a transaction is
    /// committed on the broker, out of the harness's sight. A test that runs in both modes
    /// asserts on the recorded form, and asserts on those in process.
    ///
    /// The per-message options of each message come from the harness's record in both modes:
    /// the options every runtime publish to this broker carried, matched in process to the
    /// broker's log by payload. A message the test published itself has none. Where the broker
    /// evicted older messages, the record pairs with what is left only when it holds every
    /// publish the broker took; otherwise a message with the bytes of a recorded publish has no
    /// options the harness can name.
    #[must_use]
    pub fn published<T>(&self, name: &str) -> PublishedAssertions<T> {
        let coordinator = self.harness.coordinator;
        let recorded = coordinator.published(self.scope_id, name);
        let (messages, options) = match self.transport {
            Transport::InProcess(testable) => {
                let messages = testable.published(name);
                let options = attribute(&messages, &recorded, testable.evicted(name));
                (messages, options)
            }
            Transport::Live { .. } => split_record(recorded),
        };
        let target = PublishTarget::Channel {
            scope_id: self.scope_id,
            name: name.to_owned(),
        };
        PublishedAssertions::new(coordinator, target, name.to_owned(), messages, options)
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::iter;
    use std::marker::PhantomData;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll};
    use std::thread;

    use ruststream_core::OutgoingMessage;
    use ruststream_runtime::{BoxError, LocalBoxFuture};

    use super::{InjectSink, Target, publish_live};

    /// A publish that is pending on its first poll and woken from another thread, holding what a
    /// client holds that is not `Send`.
    struct PendingOnce(bool, PhantomData<Rc<()>>);

    impl Future for PendingOnce {
        type Output = Result<(), BoxError>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.0 {
                return Poll::Ready(Ok(()));
            }
            self.0 = true;
            let waker = cx.waker().clone();
            thread::spawn(move || waker.wake());
            Poll::Pending
        }
    }

    fn pending_publish<'m>(
        _connected: &'m (dyn Any + Send + Sync),
        _msg: OutgoingMessage<'m>,
    ) -> LocalBoxFuture<'m, Result<(), BoxError>> {
        Box::pin(PendingOnce(false, PhantomData))
    }

    /// A live publish that is pending resumes on whichever worker the runtime picks, so a
    /// future that is not `Send` must not be tied to the worker that first polled it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pending_live_publish_resumes_on_another_worker() {
        let connected: &'static (dyn Any + Send + Sync) = &();
        let tasks: Vec<_> = iter::repeat_with(|| {
            tokio::spawn(async move {
                publish_live(
                    pending_publish,
                    connected,
                    OutgoingMessage::new("n", &b"x"[..]),
                )
                .await
            })
        })
        .take(64)
        .collect();
        for task in tasks {
            task.await.unwrap().unwrap();
        }
    }

    /// The sink travels inside a publish builder, which never hands it back, so its `Debug` is
    /// reachable only from here. It names the type and elides the broker handle it borrows.
    #[test]
    fn the_injection_sink_names_itself_without_its_broker() {
        let sink = InjectSink(Target::Ambiguous);
        assert_eq!(format!("{sink:?}"), "InjectSink { .. }");
    }
}
