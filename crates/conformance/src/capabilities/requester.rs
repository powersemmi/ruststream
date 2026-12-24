//! The suite of a broker that sends requests.

use std::fmt;
use std::time::Duration;

use futures::Stream;
use tokio::time::{Instant, sleep};

use super::request_reply::{RoundTrip, respond, round_trips, settle_reply};
use super::{DEFAULT_TIMEOUT, MISS_TIMEOUT, ack_or_unsupported, promptly, within};
use crate::harness::expect_next;
use crate::helpers::unique_subject;
use crate::lifecycle::shutdown_within;
use ruststream_core::{
    Connected, FromFramework, IncomingMessage, NoResponse, OutgoingMessage, PendingResponse,
    Publisher, Requester, SendBroker, Settle, Subscriber, SubscriptionSource,
};

/// The time of the request whose wait starts late.
const LATE_WAIT: Duration = Duration::from_secs(1);

/// A request sent and waited for in one go.
struct InTwoSteps<Req>(Req);

impl<Req: Requester> RoundTrip for InTwoSteps<Req> {
    type Reply = <Req::Pending as PendingResponse>::Response;

    async fn round_trip(
        &self,
        subject: &str,
        payload: &[u8],
        wait: Duration,
    ) -> Result<Self::Reply, String> {
        let pending = send(&self.0, subject, payload, Some(wait))
            .await
            .map_err(|err| err.to_string())?;
        pending.wait().await.map_err(|err| err.to_string())
    }
}

/// Sends `payload` as a request to `subject`.
async fn send<Req: Requester>(
    requester: &Req,
    subject: &str,
    payload: &[u8],
    timeout: Option<Duration>,
) -> Result<Req::Pending, Req::Error> {
    requester
        .send_request(
            OutgoingMessage::new(subject, payload),
            None,
            timeout,
            FromFramework::__VALUE,
        )
        .await
}

/// Verifies the [`Requester`] contract.
///
/// Everything [`request_reply`](super::request_reply) checks holds for a request that is sent and
/// waited for: the response reaches the request it belongs to, with two in flight at once and after
/// one that timed out, whatever runtime sent it, and a request after the shutdown is refused at
/// once. On top of it:
///
/// * the request is with the responder once the sending is done, before anybody waits;
/// * a response that comes before the wait is kept, past the time of the request too;
/// * the time counts from the sending, and [`time_left`](PendingResponse::time_left) says what is
///   left of it;
/// * a request nobody responds to ends in [`NoResponse::TimedOut`], and not in the broker's own
///   error;
/// * a dropped request gives its response up: the late response reaches no other request.
///
/// The factories are those of [`request_reply`](super::request_reply).
///
/// # Examples
///
/// ```no_run
/// # async fn run() {
/// use ruststream::conformance::capabilities;
/// use ruststream::memory::{MemoryBroker, MemorySource};
///
/// capabilities::requester(
///     MemoryBroker::new,
///     |name| MemorySource::new(name),
///     |broker| broker.requester(),
///     |broker| broker.publisher(),
/// )
/// .await;
/// # }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if any step violates the contract.
pub async fn requester<B, MkBroker, Src, MkSrc, Req, MkReq, Pub, MkPub>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_requester: MkReq,
    make_publisher: MkPub,
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: SubscriptionSource<Connected<B>> + Send,
    Src::Subscriber: Send,
    MkSrc: Fn(&str) -> Src,
    Req: Requester + 'static,
    MkReq: Fn(&Connected<B>) -> Req,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    round_trips(
        &make_broker,
        &make_source,
        |connected: &Connected<B>| InTwoSteps(make_requester(connected)),
        &make_publisher,
    )
    .await;

    let subject = unique_subject("conformance.requester");
    let without_response = format!("{subject}.void");
    let connected = within(make_broker().connect(), "requester: connect")
        .await
        .expect("broker must connect");
    let mut responder = within(
        make_source(&subject).subscribe(&connected),
        "requester: subscribe",
    )
    .await
    .expect("responder subscription must open after connect");
    let publisher = make_publisher(&connected);
    let requester = make_requester(&connected);
    {
        let mut inbox = std::pin::pin!(responder.stream());
        early_response_is_kept(&requester, &publisher, &mut inbox, &subject).await;
        dropped_request_gives_its_response_up(&requester, &publisher, &mut inbox, &subject).await;
    }
    time_counts_from_the_sending(&requester, &without_response).await;
    shutdown_within(connected, "requester").await;
}

/// The responder has the request and responds before the requester waits, and the requester comes
/// back for the response once the time of the request is over.
async fn early_response_is_kept<Req, Pub, S, M, E>(
    requester: &Req,
    publisher: &Pub,
    inbox: &mut S,
    subject: &str,
) where
    Req: Requester,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let pending = within(
        send(requester, subject, b"early", Some(LATE_WAIT)),
        "requester: sending the request with an early response",
    )
    .await
    .expect("requester: a request must be sent");
    // Nobody waits yet: a requester that sends on the first wait never gets here.
    let request = expect_next(
        &mut *inbox,
        "requester: the request must be with the responder once it is sent, before anybody \
         waits for its response",
    )
    .await;
    respond(publisher, &request, b"re:early")
        .await
        .expect("response publish failed");
    ack_or_unsupported(
        request,
        "requester responder, the request with an early response",
    )
    .await;

    // Past the time of the request, and long enough for the response to have crossed the wire.
    sleep(LATE_WAIT + MISS_TIMEOUT).await;
    let response = within(
        pending.wait(),
        "requester: waiting for a response that is here",
    )
    .await
    .unwrap_or_else(|err| {
        panic!(
            "requester: a response that came in time, before anybody waited for it, must be kept \
             for the requester; got: {err}"
        )
    });
    assert_eq!(
        response.payload(),
        b"re:early",
        "requester: the response must carry the responder's payload",
    );
    settle_reply(response).await;
}

/// A request is dropped, its response comes anyway, and the next request gets its own.
async fn dropped_request_gives_its_response_up<Req, Pub, S, M, E>(
    requester: &Req,
    publisher: &Pub,
    inbox: &mut S,
    subject: &str,
) where
    Req: Requester,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let dropped = within(
        send(requester, subject, b"dropped", Some(DEFAULT_TIMEOUT)),
        "requester: sending the request that is dropped",
    )
    .await
    .expect("requester: a request must be sent");
    let request = expect_next(&mut *inbox, "requester: the request that is dropped").await;
    drop(dropped);
    // Nobody waits on that address any more, so a transport may refuse the publish; either way
    // the response must reach no other request.
    let _ = respond(publisher, &request, b"re:dropped").await;
    ack_or_unsupported(request, "requester responder, the request that is dropped").await;

    // The policy says how long this one waits.
    let next = within(
        send(requester, subject, b"next", None),
        "requester: sending the request after the dropped one",
    )
    .await
    .expect("requester: a request must be sent");
    let request = expect_next(&mut *inbox, "requester: the request after the dropped one").await;
    respond(publisher, &request, b"re:next")
        .await
        .expect("response publish failed");
    ack_or_unsupported(
        request,
        "requester responder, the request after the dropped one",
    )
    .await;
    let response = within(
        next.wait(),
        "requester: the response to the request after the dropped one",
    )
    .await
    .unwrap_or_else(|err| {
        panic!("requester: a request after a dropped one must get its response; got: {err}")
    });
    assert_eq!(
        response.payload(),
        b"re:next",
        "requester: the response to a dropped request was handed to the next one; it must be \
         given up with the request",
    );
    settle_reply(response).await;
}

/// The requester starts to wait when the time of the request is already over: the wait ends at
/// once.
async fn time_counts_from_the_sending<Req: Requester>(requester: &Req, without_response: &str) {
    let pending = within(
        send(requester, without_response, b"void", Some(LATE_WAIT)),
        "requester: sending a request nobody responds to",
    )
    .await;
    // A transport that knows nobody listens may say so at once.
    let Ok(pending) = pending else { return };
    let left = pending.time_left();
    assert!(
        left <= LATE_WAIT,
        "requester: a request just sent says it has {left:?} left of {LATE_WAIT:?}",
    );
    sleep(LATE_WAIT).await;
    assert_eq!(
        pending.time_left(),
        Duration::ZERO,
        "requester: the time of the request is over, and it must have none left",
    );
    let waiting = Instant::now();
    match promptly(pending.wait(), "requester: a wait that starts too late").await {
        Err(NoResponse::TimedOut) => {}
        // The broker told the requester that nobody listens.
        Err(NoResponse::Failed(_)) => return,
        Err(err) => panic!("requester: a request nobody responds to must time out; got: {err}"),
        Ok(_) => panic!("requester: a request nobody responds to got a response"),
    }
    let waited = waiting.elapsed();
    assert!(
        waited < LATE_WAIT / 2,
        "requester: the time counts from the sending, so a wait that starts once it is over ends \
         at once; this one took {waited:?}",
    );
}
