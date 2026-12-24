//! Requesters that break what the sent request adds: when it is sent, what waits in it, how its
//! time runs and what dropping it gives up.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::{Instant, timeout, timeout_at};

use crate::capabilities::requester;
use crate::helpers::unique_subject;
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryMessage, MemoryPendingResponse, MemoryPublisher,
    MemoryRequester, MemorySource, MemorySubscriber, RequestError,
};
use ruststream_core::{
    BytesMut, FromFramework, Headers, NoResponse, OutgoingMessage, PendingResponse, PublishOutcome,
    Publisher, Requester, Subscribe, Subscriber, Take,
};

/// The fault a double has.
#[derive(Debug, Clone, Copy)]
enum Fault {
    /// The request goes out when somebody starts to wait for its response.
    SendsOnWait,
    /// A wait that starts after the time of the request gives up without looking at its inbox.
    ForgetsAnEarlyResponse,
    /// The time runs from the start of the wait.
    CountsFromTheWait,
    /// The time runs from the sending, and the request says it has all of it left.
    KeepsAllItsTime,
    /// Every request of the publisher reads one inbox, a dropped one's response included.
    SharesItsInbox,
    /// A request that is dropped leaves its inbox to the next one, with the response in it.
    ReusesADroppedInbox,
}

#[derive(Clone)]
struct RequesterWithFault {
    inner: MemoryRequester,
    publisher: MemoryPublisher,
    connected: ConnectedMemoryBroker,
    inbox_name: String,
    inbox: Arc<AsyncMutex<Option<MemorySubscriber>>>,
    spare: Spare,
    fault: Fault,
}

/// The inbox a dropped request left behind, with its name.
type Spare = Arc<Mutex<Option<(String, MemorySubscriber)>>>;

/// An inbox of one request, which goes to the next one when nobody waited on it.
struct Reused {
    inbox: Option<(String, MemorySubscriber)>,
    spare: Spare,
}

impl Drop for Reused {
    fn drop(&mut self) {
        if let Some(inbox) = self.inbox.take() {
            *self.spare.lock().unwrap() = Some(inbox);
        }
    }
}

impl RequesterWithFault {
    fn new(connected: &ConnectedMemoryBroker, fault: Fault) -> Self {
        Self {
            inner: connected.requester(),
            publisher: connected.publisher(),
            connected: connected.clone(),
            inbox_name: unique_subject("faulty.requester"),
            inbox: Arc::new(AsyncMutex::new(None)),
            spare: Spare::default(),
            fault,
        }
    }

    /// Publishes `msg` as a request whose response goes to `reply_to`.
    async fn publish_from(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        reply_to: &str,
        by: FromFramework,
    ) -> Result<(), RequestError> {
        let (name, payload, mut headers) = msg.into_parts();
        headers.insert("reply-to", reply_to.to_owned());
        let request = OutgoingMessage::with_payload(name, payload).with_headers(headers);
        self.publisher
            .send(request, None, by)
            .await
            .map_err(|_| RequestError::ShutDown)
    }
}

impl Publisher for RequesterWithFault {
    type Payload = Take;
    type Error = RequestError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, RequestError, Take> {
        self.inner.send(msg, options, by).await
    }
}

/// A request kept back until its wait.
struct Unsent {
    requester: MemoryRequester,
    name: String,
    payload: BytesMut,
    headers: Headers,
    timeout: Duration,
}

enum FaultyPending {
    Unsent(Box<Unsent>),
    Sent {
        inner: MemoryPendingResponse,
        until: Instant,
        timeout: Duration,
        fault: Fault,
    },
    Shared {
        inbox: Arc<AsyncMutex<Option<MemorySubscriber>>>,
        until: Instant,
    },
    Reused {
        inbox: Reused,
        until: Instant,
    },
}

/// The next message on `inbox` before `until`, as the response.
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

impl fmt::Debug for FaultyPending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultyPending")
    }
}

impl PendingResponse for FaultyPending {
    type Response = MemoryMessage;
    type Error = RequestError;

    // The shared inbox's lock is held across the wait on purpose: that is the fault.
    #[allow(clippy::significant_drop_tightening)]
    async fn wait(self) -> Result<MemoryMessage, NoResponse<RequestError>> {
        match self {
            Self::Unsent(request) => {
                let msg = OutgoingMessage::with_payload(&request.name, request.payload)
                    .with_headers(request.headers);
                request
                    .requester
                    .send_request(msg, None, Some(request.timeout), FromFramework::__VALUE)
                    .await
                    .map_err(NoResponse::Failed)?
                    .wait()
                    .await
            }
            Self::Sent {
                inner,
                until,
                timeout: whole,
                fault,
            } => match fault {
                Fault::ForgetsAnEarlyResponse if until <= Instant::now() => {
                    Err(NoResponse::TimedOut)
                }
                Fault::CountsFromTheWait => timeout(whole, inner.wait())
                    .await
                    .unwrap_or(Err(NoResponse::TimedOut)),
                _ => inner.wait().await,
            },
            Self::Shared { inbox, until } => {
                let mut inbox = inbox.lock().await;
                next_response(inbox.as_mut().expect("the shared inbox is open"), until).await
            }
            Self::Reused { mut inbox, until } => {
                let (_, mut inbox) = inbox.inbox.take().expect("a request has its inbox");
                next_response(&mut inbox, until).await
            }
        }
    }

    fn time_left(&self) -> Duration {
        match self {
            Self::Unsent(request) => request.timeout,
            Self::Sent {
                fault: Fault::KeepsAllItsTime,
                timeout,
                ..
            } => *timeout,
            Self::Sent { until, .. } | Self::Shared { until, .. } | Self::Reused { until, .. } => {
                until.saturating_duration_since(Instant::now())
            }
        }
    }
}

impl Requester for RequesterWithFault {
    type Pending = FaultyPending;

    async fn send_request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        options: Option<&()>,
        timeout: Option<Duration>,
        by: FromFramework,
    ) -> Result<FaultyPending, RequestError> {
        let timeout = timeout.unwrap_or(Duration::from_secs(2));
        let until = Instant::now() + timeout;
        match self.fault {
            Fault::SendsOnWait => {
                let (name, payload, headers) = msg.into_parts();
                Ok(FaultyPending::Unsent(Box::new(Unsent {
                    requester: self.inner.clone(),
                    name: name.to_owned(),
                    payload,
                    headers,
                    timeout,
                })))
            }
            Fault::SharesItsInbox => {
                {
                    let mut inbox = self.inbox.lock().await;
                    if inbox.is_none() {
                        let opened = Subscribe::subscribe(&self.connected, &self.inbox_name).await;
                        *inbox = Some(opened.map_err(|_| RequestError::ShutDown)?);
                    }
                }
                self.publish_from(msg, &self.inbox_name, by).await?;
                Ok(FaultyPending::Shared {
                    inbox: Arc::clone(&self.inbox),
                    until,
                })
            }
            Fault::ReusesADroppedInbox => {
                let spare = self.spare.lock().unwrap().take();
                let (address, inbox) = if let Some(spare) = spare {
                    spare
                } else {
                    let address = unique_subject("faulty.requester");
                    let inbox = Subscribe::subscribe(&self.connected, &address)
                        .await
                        .map_err(|_| RequestError::ShutDown)?;
                    (address, inbox)
                };
                self.publish_from(msg, &address, by).await?;
                Ok(FaultyPending::Reused {
                    inbox: Reused {
                        inbox: Some((address, inbox)),
                        spare: Arc::clone(&self.spare),
                    },
                    until,
                })
            }
            // The inbox outlives the time of the request, so the fault alone decides.
            fault => Ok(FaultyPending::Sent {
                inner: self
                    .inner
                    .send_request(
                        msg,
                        options,
                        Some(match fault {
                            Fault::CountsFromTheWait => Duration::from_secs(60),
                            _ => timeout,
                        }),
                        by,
                    )
                    .await?,
                until,
                timeout,
                fault,
            }),
        }
    }
}

async fn check(fault: Fault) {
    requester(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| RequesterWithFault::new(broker, fault),
        |broker| broker.publisher(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "once it is sent, before anybody waits")]
async fn the_suite_catches_a_request_sent_by_its_wait() {
    check(Fault::SendsOnWait).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "must be kept for the requester")]
async fn the_suite_catches_an_early_response_that_is_lost() {
    check(Fault::ForgetsAnEarlyResponse).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "the time counts from the sending")]
async fn the_suite_catches_time_that_runs_from_the_wait() {
    check(Fault::CountsFromTheWait).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "it must have none left")]
async fn the_suite_catches_a_request_that_never_runs_out() {
    check(Fault::KeepsAllItsTime).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "resolved the next request; a late reply must be discarded")]
async fn the_suite_catches_requests_that_share_an_inbox() {
    check(Fault::SharesItsInbox).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "the response to a dropped request was handed to the next one")]
async fn the_suite_catches_a_dropped_response_handed_on() {
    check(Fault::ReusesADroppedInbox).await;
}
