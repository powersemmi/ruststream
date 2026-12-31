//! Requesters whose correlation or shutdown is broken.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::{Instant, sleep, timeout_at};

use crate::capabilities::requester;
use crate::helpers::unique_subject;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryMessage, MemoryPendingResponse, MemoryPublisher,
    MemoryRequester, MemorySource, MemorySubscriber, RequestError,
};
use ruststream_core::{
    BytesMut, FromFramework, NoResponse, OutgoingMessage, PendingResponse, PublishOutcome,
    Publisher, Requester, Subscribe, Subscriber, Take,
};

/// How long a request waits when the call does not say.
const DEFAULT_WAIT: Duration = Duration::from_secs(10);

/// Publishes a request with `reply_to` in its headers, through a plain publisher.
async fn publish_request(
    publisher: &MemoryPublisher,
    msg: OutgoingMessage<'_, BytesMut>,
    reply_to: &str,
) -> Result<(), RequestError> {
    let (name, payload, mut headers) = msg.into_parts();
    headers.insert("reply-to", reply_to.to_owned());
    // Set the way a requester that matches replies by it sets one, so the responder echoes it.
    headers.insert("correlation-id", unique_subject("faulty.correlation"));
    publisher
        .send(
            OutgoingMessage::with_payload(name, payload).with_headers(headers),
            None,
            FromFramework::__VALUE,
        )
        .await
        .map_err(|_| RequestError::ShutDown)
}

/// Waits for the next message on `inbox` until `until`, as the response.
async fn next_response(
    inbox: &mut MemorySubscriber,
    until: Instant,
) -> Result<MemoryMessage, NoResponse<RequestError>> {
    let mut stream = std::pin::pin!(inbox.stream());
    match timeout_at(until, stream.next()).await {
        Ok(Some(Ok(response))) => Ok(response),
        Ok(_) => Err(NoResponse::Failed(RequestError::ShutDown)),
        Err(_) => Err(NoResponse::TimedOut),
    }
}

/// The requester fault a double has.
#[derive(Debug, Clone, Copy)]
enum RequestFault {
    /// Every request shares one long-lived reply subscription and takes whatever arrives on it
    /// next, a late reply included.
    SharedInbox,
    /// Every request opens its own reply subscription, but under one fixed name, so two requests
    /// in flight at once each see both replies.
    FixedInboxName,
    /// A request whose publish fails waits out its timeout instead of returning the error.
    WaitsAfterShutdown,
}

#[derive(Clone)]
struct FaultyRequester {
    connected: ConnectedMemoryBroker,
    publisher: MemoryPublisher,
    requester: MemoryRequester,
    inbox_name: String,
    shared: Arc<AsyncMutex<Option<MemorySubscriber>>>,
    fault: RequestFault,
}

impl FaultyRequester {
    fn new(connected: &ConnectedMemoryBroker, fault: RequestFault) -> Self {
        Self {
            connected: connected.clone(),
            publisher: connected.publisher(),
            requester: connected.requester(),
            inbox_name: unique_subject("faulty.inbox"),
            shared: AsyncMutex::new(None).into(),
            fault,
        }
    }
}

impl Publisher for FaultyRequester {
    type Payload = Take;
    type Error = RequestError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, RequestError, Take> {
        self.requester.send(msg, options, by).await
    }
}

/// What waits for the response of a faulty request.
enum FaultyPending {
    /// The one inbox every request of the publisher reads.
    Shared {
        inbox: Arc<AsyncMutex<Option<MemorySubscriber>>>,
        until: Instant,
    },
    /// An inbox of this request, under the name every request takes.
    Fixed {
        inbox: Box<MemorySubscriber>,
        until: Instant,
    },
    /// The memory requester's own.
    Sound(MemoryPendingResponse),
}

impl PendingResponse for FaultyPending {
    type Response = MemoryMessage;
    type Error = RequestError;

    // The shared inbox's lock is held across the whole wait on purpose: one reply subscription
    // serves every request in turn, which is the fault that double has.
    #[allow(clippy::significant_drop_tightening)]
    async fn wait(self) -> Result<MemoryMessage, NoResponse<RequestError>> {
        match self {
            Self::Shared { inbox, until } => {
                let mut shared = inbox.lock().await;
                let inbox = shared
                    .as_mut()
                    .expect("the sending opened the shared inbox");
                next_response(inbox, until).await
            }
            Self::Fixed { mut inbox, until } => next_response(&mut inbox, until).await,
            Self::Sound(pending) => pending.wait().await,
        }
    }

    fn time_left(&self) -> Duration {
        match self {
            Self::Shared { until, .. } | Self::Fixed { until, .. } => {
                until.saturating_duration_since(Instant::now())
            }
            Self::Sound(pending) => pending.time_left(),
        }
    }
}

impl Requester for FaultyRequester {
    type Pending = FaultyPending;

    async fn send_request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        options: Option<&()>,
        timeout: Option<Duration>,
        by: FromFramework,
    ) -> Result<FaultyPending, RequestError> {
        let wait = timeout.unwrap_or(DEFAULT_WAIT);
        match self.fault {
            RequestFault::SharedInbox => {
                let mut shared = self.shared.lock().await;
                if shared.is_none() {
                    let inbox = Subscribe::subscribe(&self.connected, &self.inbox_name)
                        .await
                        .map_err(|_| RequestError::ShutDown)?;
                    *shared = Some(inbox);
                }
                drop(shared);
                publish_request(&self.publisher, msg, &self.inbox_name).await?;
                Ok(FaultyPending::Shared {
                    inbox: Arc::clone(&self.shared),
                    until: Instant::now() + wait,
                })
            }
            RequestFault::FixedInboxName => {
                let inbox = Subscribe::subscribe(&self.connected, &self.inbox_name)
                    .await
                    .map_err(|_| RequestError::ShutDown)?;
                publish_request(&self.publisher, msg, &self.inbox_name).await?;
                Ok(FaultyPending::Fixed {
                    inbox: Box::new(inbox),
                    until: Instant::now() + wait,
                })
            }
            RequestFault::WaitsAfterShutdown => {
                match self.requester.send_request(msg, options, timeout, by).await {
                    Err(RequestError::ShutDown) => {
                        sleep(wait).await;
                        Err(RequestError::ShutDown)
                    }
                    sent => sent.map(FaultyPending::Sound),
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "a reply that arrived after its request timed out resolved the next")]
async fn requester_catches_a_late_reply_handed_to_the_next_request() {
    requester(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| FaultyRequester::new(broker, RequestFault::SharedInbox),
        |broker| broker.publisher(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "two requests in flight at once must each resolve with the reply")]
async fn requester_catches_replies_crossed_between_concurrent_requests() {
    requester(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| FaultyRequester::new(broker, RequestFault::FixedInboxName),
        |broker| broker.publisher(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "a request after shutdown: still pending")]
async fn requester_catches_a_request_that_waits_after_shutdown() {
    requester(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| FaultyRequester::new(broker, RequestFault::WaitsAfterShutdown),
        |broker| broker.publisher(),
    )
    .await;
}
