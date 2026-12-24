//! Request / reply over an in-process inbox: the requester and the error a request ends with.

use std::{
    fmt,
    future::ready,
    io::Write,
    marker::PhantomData,
    str,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use ruststream_core::__alloc::bytes::Bytes;
use thiserror::Error;
use tokio::{
    sync::mpsc,
    time::{Instant, timeout_at},
};

use crate::{Discarding, MemoryDelivery, MemoryMessage, MemoryState};
use ruststream_core::{
    BytesMut, FromFramework, NoResponse, OutgoingMessage, PendingResponse, PublishOutcome,
    Publisher, Requester, Str, Take,
};
// The one-call round trip stays implemented for the services that use it.
#[allow(deprecated)]
use ruststream_core::RequestReply;

/// The name of the inbox of request `id`, built in place: written on the stack and copied once
/// into the `Arc` the registry and the `reply-to` header share.
fn inbox_name(id: u64) -> Arc<str> {
    // "_inbox." and the widest u64 take 27 bytes.
    const ROOM: usize = 32;
    let mut buf = [0_u8; ROOM];
    let mut rest = &mut buf[..];
    write!(rest, "_inbox.{id}").expect("an inbox name fits its buffer");
    let len = ROOM - rest.len();
    Arc::from(str::from_utf8(&buf[..len]).expect("an inbox name is ASCII"))
}

/// An inbox name as the bytes of a `reply-to` value, over the `Arc` the registry keeps.
///
/// `Arc<str>` does not view as bytes by itself; this holder does, so [`Bytes::from_owner`] shares
/// the name instead of copying it.
struct InboxName(Arc<str>);

impl AsRef<[u8]> for InboxName {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// Errors returned by [`MemoryRequester`] operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RequestError {
    /// No reply arrived in the request inbox before the timeout elapsed.
    #[error("no reply to \"{subject}\" within {timeout:?}")]
    Timeout {
        /// The subject the request was published to.
        subject: String,
        /// How long the requester waited for a reply.
        timeout: Duration,
    },
    /// The operation ran through a handle aliasing a bus that was shut down
    /// ([`ConnectedBroker::shutdown`](ruststream_core::ConnectedBroker::shutdown)) and not revived by a
    /// sibling clone's [`Broker::connect`](ruststream_core::Broker::connect).
    #[error("the memory broker is shut down")]
    ShutDown,
}

/// How long a request of [`MemoryRequest`](crate::MemoryRequest) waits for its response when
/// neither the policy nor the call says.
pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Publisher that sends requests, returned by
/// [`MemoryBroker::requester`](crate::MemoryBroker::requester).
///
/// A request is published with an in-process inbox of its own in the `reply-to` header, and its
/// response is the first message delivered to that inbox. A responder reads `reply-to` from the
/// headers of the request and publishes the response there. A plain publish is the usual fanout.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Deserialize)]
/// struct Quote {
///     price: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "quotes.request", response = Quote)]
/// struct QuoteRequest {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(QuoteRequest)]
/// struct Pricing;
///
/// #[subscriber("orders")]
/// async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
///     match pricing.message(&QuoteRequest { id: order.id }).request().response().await {
///         Ok(quote) => {
///             tracing::info!(order.id, quote.price, "priced");
///             HandlerOutcome::ack()
///         }
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(price).out(Pricing, Request)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct MemoryRequester {
    state: Arc<MemoryState>,
    timeout: Duration,
}

impl MemoryRequester {
    pub(crate) fn new(state: Arc<MemoryState>, timeout: Duration) -> Self {
        Self { state, timeout }
    }
}

impl fmt::Debug for MemoryRequester {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryRequester").finish_non_exhaustive()
    }
}

impl Publisher for MemoryRequester {
    // The same bus, kept the same way: see `MemoryPublisher`.
    type Payload = Take;
    type Error = RequestError;
    type Options = ();

    fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        _options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Take>> {
        let (name, payload, headers) = msg.into_parts();
        ready(
            self.state
                .fanout_unsent(name, payload, headers)
                .map_err(|unsent| (*unsent).returned_as(name, |_| RequestError::ShutDown)),
        )
    }
}

/// The registration of a request's inbox, taken off the bus when the response has come or
/// the request is given up.
struct Inbox {
    state: Arc<MemoryState>,
    name: Arc<str>,
}

impl Drop for Inbox {
    fn drop(&mut self) {
        self.state.unregister(&self.name);
    }
}

/// What waits for the response to a request sent through a [`MemoryRequester`].
///
/// It holds the request's inbox: a response that comes before [`wait`](PendingResponse::wait) is
/// called is kept there, and dropping this value takes the inbox off the bus.
pub struct MemoryPendingResponse {
    responses: mpsc::UnboundedReceiver<MemoryDelivery>,
    until: Option<Instant>,
    // Dropped with the value, whichever way the request ends.
    _inbox: Inbox,
}

impl fmt::Debug for MemoryPendingResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryPendingResponse")
            .finish_non_exhaustive()
    }
}

impl PendingResponse for MemoryPendingResponse {
    /// A response arrives on a single-use inbox rather than a subscription, so it carries no
    /// position and no seeker whichever broker the requester came from.
    type Response = MemoryMessage<Discarding>;
    type Error = RequestError;

    async fn wait(mut self) -> Result<Self::Response, NoResponse<RequestError>> {
        let response = match self.until {
            Some(until) => timeout_at(until, self.responses.recv())
                .await
                .map_err(|_| NoResponse::TimedOut)?,
            None => self.responses.recv().await,
        };
        // The registration holds the only sender, so the channel closes when the bus shuts down.
        let response = response.ok_or(NoResponse::Failed(RequestError::ShutDown))?;
        Ok(MemoryMessage {
            delivery: Some(response),
            subscription: None,
            // The response is consumed here, not by a dispatch loop, and its enqueue was not
            // counted (see `fanout`), so it carries no coordinator.
            #[cfg(feature = "testing")]
            coordinator: None,
            mode: PhantomData,
        })
    }

    fn time_left(&self) -> Duration {
        self.until.map_or(Duration::MAX, |until| {
            until.saturating_duration_since(Instant::now())
        })
    }
}

impl Requester for MemoryRequester {
    type Pending = MemoryPendingResponse;

    fn send_request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        _options: Option<&Self::Options>,
        timeout: Option<Duration>,
        _by: FromFramework,
    ) -> impl Future<Output = Result<Self::Pending, Self::Error>> {
        ready(self.open(msg, timeout.unwrap_or(self.timeout)))
    }
}

impl MemoryRequester {
    /// Opens an inbox, publishes `msg` with its name, and hands the inbox over.
    fn open(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        timeout: Duration,
    ) -> Result<MemoryPendingResponse, RequestError> {
        let id = self.state.inbox_seq.fetch_add(1, Ordering::Relaxed);
        let name = inbox_name(id);
        let (tx, responses) = mpsc::unbounded_channel();
        self.state
            .register_shared(Arc::clone(&name), tx)
            .map_err(|_| RequestError::ShutDown)?;
        let inbox = Inbox {
            state: Arc::clone(&self.state),
            name,
        };

        // The inbox is written into the request's own map rather than into a copy of it.
        let (subject, payload, mut headers) = msg.into_parts();
        headers.insert(
            Str::from_static("reply-to"),
            Bytes::from_owner(InboxName(Arc::clone(&inbox.name))),
        );
        self.state
            .fanout(subject, payload, headers)
            .map_err(|_| RequestError::ShutDown)?;
        Ok(MemoryPendingResponse {
            responses,
            // A time too long for the clock to hold is no limit at all.
            until: Instant::now().checked_add(timeout),
            _inbox: inbox,
        })
    }
}

// The one-call round trip of the services written before the builder's `.request()`.
#[allow(deprecated)]
impl RequestReply for MemoryRequester {
    type Reply = MemoryMessage<Discarding>;

    async fn request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        wait: Duration,
    ) -> Result<Self::Reply, Self::Error> {
        // The name is the caller's buffer, so it outlives the message consumed here.
        let subject = msg.name();
        let response = self.open(msg, wait)?.wait().await;
        response.map_err(|err| match err {
            NoResponse::Failed(source) => source,
            _ => RequestError::Timeout {
                subject: subject.to_owned(),
                timeout: wait,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::pin::pin;
    use std::task::Poll;

    use futures::StreamExt;
    use tokio::time::advance;

    use super::*;
    use crate::capability::tests::replaying;
    use crate::{Bus, LogMode, MemoryBroker, MemorySubscriber};
    use ruststream_core::{
        Broker, ConnectedBroker, IncomingMessage, PublishMessageError, Settle, Subscriber,
    };

    /// Requests `ping` on `subject`, waiting as long as `timeout` says.
    async fn send(
        requester: &MemoryRequester,
        subject: &str,
        timeout: Option<Duration>,
    ) -> Result<MemoryPendingResponse, RequestError> {
        let request = OutgoingMessage::new(subject, b"ping".as_slice());
        requester
            .send_request(request, None, timeout, FromFramework::__VALUE)
            .await
    }

    /// Publishes `payload` through the requester itself.
    async fn publish(
        requester: &MemoryRequester,
        name: &str,
        payload: &[u8],
    ) -> Result<(), RequestError> {
        requester
            .send(
                OutgoingMessage::new(name, payload),
                None,
                FromFramework::__VALUE,
            )
            .await
            .map_err(PublishMessageError::into_error)
    }

    /// The address the next request on `service` names.
    async fn responder_inbox<Log: LogMode>(service: &mut MemorySubscriber<Log>) -> String {
        let mut stream = pin!(service.stream());
        let request = stream.next().await.unwrap().unwrap();
        assert_eq!(request.payload(), b"ping");
        let inbox = request.headers().reply_to().unwrap().to_owned();
        request.ack().await.unwrap();
        inbox
    }

    fn open_inboxes<Log: LogMode>(broker: &MemoryBroker<Log>) -> usize {
        match &*broker.state.subscribers.lock().unwrap() {
            Bus::Live(registry) => registry
                .names
                .keys()
                .filter(|name| name.starts_with("_inbox."))
                .count(),
            Bus::ShutDown(_) => 0,
        }
    }

    /// The response comes before anybody waits for it, and stays even past the time of the
    /// request; the inbox goes with it.
    #[tokio::test(start_paused = true)]
    async fn an_early_response_waits_in_the_request() {
        let broker = MemoryBroker::new();
        let mut service = broker.subscribe("svc.echo");
        let requester = broker.requester();

        let pending = send(&requester, "svc.echo", Some(Duration::from_secs(1)))
            .await
            .unwrap();
        let inbox = responder_inbox(&mut service).await;
        publish(&requester, &inbox, b"pong").await.unwrap();
        advance(Duration::from_secs(5)).await;

        assert_eq!(pending.time_left(), Duration::ZERO);
        assert_eq!(pending.wait().await.unwrap().payload(), b"pong");
        assert_eq!(open_inboxes(&broker), 0);
    }

    /// The time counts from the sending: work done before the wait is part of it.
    #[tokio::test(start_paused = true)]
    async fn the_time_of_a_request_runs_from_its_sending() {
        let broker = MemoryBroker::new();
        let requester = broker.requester();

        let pending = send(&requester, "svc.void", Some(Duration::from_secs(5)))
            .await
            .unwrap();
        advance(Duration::from_secs(3)).await;
        assert_eq!(pending.time_left(), Duration::from_secs(2));

        let waiting = Instant::now();
        assert_eq!(
            pending.wait().await.unwrap_err().to_string(),
            "no response came in time"
        );
        assert_eq!(waiting.elapsed(), Duration::from_secs(2));
        assert_eq!(open_inboxes(&broker), 0);
    }

    /// The policy says how long, and a time no clock can hold is no limit.
    #[tokio::test(start_paused = true)]
    async fn a_request_takes_the_time_of_its_policy() {
        let broker = MemoryBroker::new();
        let requester = broker.requester();
        let pending = send(&requester, "svc.void", None).await.unwrap();
        assert_eq!(pending.time_left(), DEFAULT_TIMEOUT);

        let mut service = broker.subscribe("svc.echo");
        let endless = send(&requester, "svc.echo", Some(Duration::MAX))
            .await
            .unwrap();
        let inbox = responder_inbox(&mut service).await;
        assert!(endless.time_left() > Duration::from_secs(1 << 30));
        publish(&requester, &inbox, b"pong").await.unwrap();
        assert_eq!(endless.wait().await.unwrap().payload(), b"pong");
    }

    /// A request that is dropped, before or while it is waited for, takes its inbox with it, and
    /// a late response reaches nobody.
    #[tokio::test]
    async fn a_dropped_request_closes_its_inbox() {
        let broker = MemoryBroker::new();
        let mut service = broker.subscribe("svc.echo");
        let requester = broker.requester();

        let pending = send(&requester, "svc.echo", None).await.unwrap();
        let inbox = responder_inbox(&mut service).await;
        assert_eq!(open_inboxes(&broker), 1);
        drop(pending);
        assert_eq!(open_inboxes(&broker), 0);
        publish(&requester, &inbox, b"late").await.unwrap();

        {
            let mut waiting = pin!(send(&requester, "svc.echo", None).await.unwrap().wait());
            let first = poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await;
            assert!(first.is_pending());
            assert_eq!(open_inboxes(&broker), 1);
        }
        assert_eq!(open_inboxes(&broker), 0);
    }

    #[tokio::test]
    async fn requests_after_shutdown_are_refused_and_open_ones_fail() {
        let broker = MemoryBroker::new();
        let requester = broker.requester();
        let connected = broker.connect().await.unwrap();
        let open = send(&requester, "svc.void", None).await.unwrap();
        connected.shutdown().await.unwrap();

        assert!(matches!(
            open.wait().await,
            Err(NoResponse::Failed(RequestError::ShutDown))
        ));
        assert!(matches!(
            send(&requester, "svc.echo", None).await,
            Err(RequestError::ShutDown)
        ));
        assert!(matches!(
            publish(&requester, "svc.echo", b"ping").await,
            Err(RequestError::ShutDown)
        ));
    }

    #[tokio::test]
    async fn a_publish_refused_after_shutdown_returns_the_message() {
        let broker = MemoryBroker::new();
        let requester = broker.requester();
        let connected = broker.connect().await.unwrap();
        connected.shutdown().await.unwrap();

        let refused = requester
            .send(
                OutgoingMessage::new("svc.echo", b"ping".as_slice()),
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect_err("a dead bus refuses the publish");

        let message = refused.message().expect("the refusal returns the message");
        assert_eq!(message.name(), "svc.echo");
        assert_eq!(message.payload(), b"ping");
        assert!(matches!(refused.into_error(), RequestError::ShutDown));
    }

    /// The inbox is named once: the registry key and the `reply-to` value the responder reads are
    /// the same bytes, so reading the header back is a reference count, not a copy.
    #[tokio::test]
    async fn the_reply_address_is_the_name_the_registry_holds() {
        let broker = MemoryBroker::new();
        let mut service = broker.subscribe("svc.echo");
        let _pending = send(&broker.requester(), "svc.echo", None).await.unwrap();

        let mut stream = pin!(service.stream());
        let request = stream.next().await.unwrap().unwrap();
        let reply_to = request.headers().get_shared("reply-to").unwrap();
        let registered = match &*broker.state.subscribers.lock().unwrap() {
            Bus::Live(registry) => registry
                .names
                .keys()
                .find(|name| name.starts_with("_inbox."))
                .map(|name| name.as_ptr()),
            Bus::ShutDown(_) => None,
        };
        assert_eq!(Some(reply_to.as_ptr()), registered);
        request.ack().await.unwrap();
    }

    /// A request inbox is used once and never subscribed again, so what a retaining broker recorded
    /// under it goes with the registration. Otherwise every exchange would leave one name, and one
    /// reply, in the log for the life of the process.
    #[tokio::test]
    async fn a_request_with_a_response_leaves_no_log_entry_for_its_inbox() {
        let broker = replaying();
        let mut service = broker.subscribe("svc.echo");
        let requester = broker.requester();

        let pending = send(&requester, "svc.echo", None).await.unwrap();
        let inbox = responder_inbox(&mut service).await;
        publish(&requester, &inbox, b"pong").await.unwrap();
        assert_eq!(pending.wait().await.unwrap().payload(), b"pong");

        let (inboxes, kept_the_subject) = {
            let log = broker.state.log.lock().unwrap();
            let inboxes: Vec<String> = log
                .recorded_names()
                .into_iter()
                .filter(|name| name.starts_with("_inbox."))
                .map(str::to_owned)
                .collect();
            (inboxes, log.name("svc.echo").is_some())
        };

        assert_eq!(inboxes, Vec::<String>::new());
        // The subject of the request itself is a real name, and stays.
        assert!(kept_the_subject);
    }

    #[test]
    fn the_debug_forms_name_their_types() {
        let broker = MemoryBroker::new();
        let requester = broker.requester();
        assert_eq!(format!("{requester:?}"), "MemoryRequester { .. }");
    }

    /// The one-call round trip of the deprecated trait.
    // The deprecated trait is the subject.
    #[allow(deprecated)]
    #[tokio::test(start_paused = true)]
    async fn the_one_call_round_trip_resolves_or_times_out() {
        let broker = MemoryBroker::new();
        let mut service = broker.subscribe("svc.echo");
        let requester = broker.requester();

        let request = OutgoingMessage::new("svc.echo", b"ping".as_slice());
        let respond = async {
            let inbox = responder_inbox(&mut service).await;
            publish(&requester, &inbox, b"pong").await.unwrap();
        };
        let (reply, ()) =
            futures::join!(requester.request(request, Duration::from_secs(1)), respond);
        assert_eq!(reply.unwrap().payload(), b"pong");

        let request = OutgoingMessage::new("svc.echo", b"ping".as_slice());
        match requester.request(request, Duration::from_secs(5)).await {
            Err(RequestError::Timeout { subject, timeout }) => {
                assert_eq!(subject, "svc.echo");
                assert_eq!(timeout, Duration::from_secs(5));
            }
            other => panic!("expected a timeout naming the subject, got {other:?}"),
        }
        assert_eq!(open_inboxes(&broker), 0);
    }
}
