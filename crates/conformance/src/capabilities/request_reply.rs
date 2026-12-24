//! The request-reply suite.

use std::fmt;
use std::time::Duration;

use futures::Stream;
use tokio::sync::oneshot;

use super::{
    AFTER_SHUTDOWN_REQUEST_TIMEOUT, DEFAULT_TIMEOUT, MISS_TIMEOUT, ack_or_unsupported, promptly,
    within,
};
use crate::harness::{expect_next, on_foreign_runtime};
use crate::helpers::unique_subject;
use crate::lifecycle::shutdown_within;
use ruststream_core::{
    Connected, FromFramework, HeaderMap, IncomingMessage, OutgoingMessage, PublishMessageError,
    Publisher, SendBroker, Settle, Subscriber, SubscriptionSource,
};

// The suite of the deprecated trait holds the crates that implement it to its contract.
#[allow(deprecated)]
use ruststream_core::RequestReply;

/// One request and its response in one call: the face the suites drive a publisher through,
/// whichever trait it implements.
pub(super) trait RoundTrip: Send + Sync {
    /// The response.
    type Reply: Settle + Send;

    /// Requests `payload` on `subject` and waits `wait` for the response.
    fn round_trip(
        &self,
        subject: &str,
        payload: &[u8],
        wait: Duration,
    ) -> impl Future<Output = Result<Self::Reply, String>> + Send;
}

/// The one call of a [`RequestReply`] publisher.
struct OneCall<Req>(Req);

// The suite of the deprecated trait holds the crates that implement it to its contract.
#[allow(deprecated)]
impl<Req: RequestReply> RoundTrip for OneCall<Req> {
    type Reply = Req::Reply;

    async fn round_trip(
        &self,
        subject: &str,
        payload: &[u8],
        wait: Duration,
    ) -> Result<Req::Reply, String> {
        self.0
            .request(OutgoingMessage::new(subject, payload), wait)
            .await
            .map_err(|err| err.to_string())
    }
}

/// Verifies the [`RequestReply`] contract.
///
/// A broker that implements [`Requester`](ruststream_core::Requester) is held to
/// [`requester`](super::requester), which covers this and what the sent request adds.
///
/// A request reaches a responder with a usable `reply-to` header, the correlated reply resolves
/// the request, and a request nobody responds to fails once its timeout elapses. Two requests in
/// flight at once each resolve with their own reply, a reply that arrives after its request timed
/// out resolves no later request, and a request through the requester after the broker shut down
/// returns an error at once.
///
/// The first request comes from a current-thread runtime on a thread of its own, which stops once
/// the reply arrives, and a second request from the suite's runtime must still resolve: what the
/// requester starts on the first request (a reply dispatcher, a reply consumer) runs on the
/// runtime the broker connected on, not on the caller's. The requester moves to that thread, so it
/// is `'static`.
///
/// The factories mirror [`harness::lifecycle`](crate::harness::lifecycle): `make_source` opens
/// the responder's subscription, `make_requester` produces the [`RequestReply`] publisher under
/// test, and `make_publisher` produces the plain publisher the responder replies through.
///
/// # Examples
///
/// ```no_run
/// # async fn run() {
/// use ruststream::conformance::capabilities;
/// use ruststream::memory::{MemoryBroker, MemorySource};
///
/// capabilities::request_reply(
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
// The suite of the deprecated trait holds the crates that implement it to its contract.
#[allow(deprecated)]
pub async fn request_reply<B, MkBroker, Src, MkSrc, Req, MkReq, Pub, MkPub>(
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
    Req: RequestReply + 'static,
    MkReq: Fn(&Connected<B>) -> Req,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    round_trips(
        make_broker,
        make_source,
        |connected: &Connected<B>| OneCall(make_requester(connected)),
        make_publisher,
    )
    .await;
}

/// The checks both suites share, through the one call each publisher offers.
pub(super) async fn round_trips<B, MkBroker, Src, MkSrc, Req, MkReq, Pub, MkPub>(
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
    Req: RoundTrip + 'static,
    MkReq: Fn(&Connected<B>) -> Req,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let subject = unique_subject("conformance.request_reply");
    // Derived from the same run, so the "nobody responds" leg cannot collide with a responder
    // another run of this suite left listening.
    let silent_subject = format!("{subject}.void");

    let connected = within(make_broker().connect(), "request_reply: connect")
        .await
        .expect("broker must connect");

    let mut responder = within(
        make_source(&subject).subscribe(&connected),
        "request_reply: subscribe",
    )
    .await
    .expect("responder subscription must open after connect");
    let publisher = make_publisher(&connected);
    let requester = make_requester(&connected);
    let mut inbox = std::pin::pin!(responder.stream());

    let requester = requests_across_runtimes(requester, &publisher, &mut inbox, &subject).await;

    late_reply_resolves_no_later_request(&requester, &publisher, &mut inbox, &subject).await;
    concurrent_requests_get_their_own_replies(&requester, &publisher, &mut inbox, &subject).await;

    let without_response = within(
        requester.round_trip(&silent_subject, b"ping", MISS_TIMEOUT),
        "request_reply: a request nobody responds to",
    )
    .await;
    assert!(
        without_response.is_err(),
        "a request nobody responds to must fail once its timeout elapses",
    );

    shutdown_within(connected, "request_reply").await;

    let after_shutdown = promptly(
        requester.round_trip(&subject, b"ping", AFTER_SHUTDOWN_REQUEST_TIMEOUT),
        "request_reply: a request after shutdown",
    )
    .await;
    assert!(
        after_shutdown.is_err(),
        "request_reply: a request through a requester that outlived the shutdown resolved; it \
         must return an error, never succeed against the dead connection",
    );
}

/// One request from a runtime that stops once its reply is in, then one from the suite's runtime:
/// both resolve with the responder's reply. Hands the requester back for the rest of the suite.
async fn requests_across_runtimes<Req, Pub, S, M, E>(
    requester: Req,
    publisher: &Pub,
    inbox: &mut S,
    subject: &str,
) -> Req
where
    Req: RoundTrip + 'static,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let respond = async {
        // One request from another runtime, then one from this one.
        for label in [
            "request_reply responder, the request from another runtime",
            "request_reply responder, the request after that runtime stopped",
        ] {
            let msg = expect_next(&mut *inbox, label).await;
            assert_eq!(
                msg.payload(),
                b"ping",
                "responder must receive the request payload"
            );
            respond(publisher, &msg, b"pong".as_slice())
                .await
                .expect("reply publish failed");
            ack_or_unsupported(msg, label).await;
        }
    };
    let requests = async {
        // The first request comes from a runtime that stops once its reply is in, the way a
        // handler on a dedicated thread requests: whatever the requester starts on it (a reply
        // dispatcher, a correlation table's reader) must run on the broker's runtime, or the
        // second request finds it gone.
        let first = subject.to_owned();
        let requester = on_foreign_runtime(async move || {
            let reply = within(
                requester.round_trip(&first, b"ping", DEFAULT_TIMEOUT),
                "request_reply: the request from another runtime",
            )
            .await
            .expect("request must resolve once the responder replies");
            assert_eq!(
                reply.payload(),
                b"pong",
                "the correlated reply must carry the responder payload"
            );
            settle_reply(reply).await;
            requester
        })
        .await;
        let reply = within(
            requester.round_trip(subject, b"ping", DEFAULT_TIMEOUT),
            "request_reply: the request after that runtime stopped",
        )
        .await
        .expect(
            "a request must resolve after an earlier one was made from a runtime that has \
                 stopped; the broker must run its internal tasks on the runtime it connected on",
        );
        assert_eq!(
            reply.payload(),
            b"pong",
            "the correlated reply must carry the responder payload"
        );
        settle_reply(reply).await;
        requester
    };

    let (requester, ()) = futures::join!(requests, respond);
    requester
}

/// A request times out while the responder holds its reply back; the reply then goes out, and the
/// next request must resolve with its own reply, not with the late one.
async fn late_reply_resolves_no_later_request<Req, Pub, S, M, E>(
    requester: &Req,
    publisher: &Pub,
    inbox: &mut S,
    subject: &str,
) where
    Req: RoundTrip,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let (timed_out, held_back) = oneshot::channel::<()>();
    let (late_sent, late_out) = oneshot::channel::<()>();

    let requests = async move {
        let late = within(
            requester.round_trip(subject, b"late", MISS_TIMEOUT),
            "request_reply: the request that times out",
        )
        .await;
        assert!(
            late.is_err(),
            "request_reply: the responder held its reply back past the request's timeout, so the \
             request must fail once {MISS_TIMEOUT:?} elapse",
        );
        let _ = timed_out.send(());
        late_out
            .await
            .expect("request_reply: the responder sends the late reply before the next request");
        let fresh = within(
            requester.round_trip(subject, b"fresh", DEFAULT_TIMEOUT),
            "request_reply: the request after the timeout",
        )
        .await
        .expect(
            "request_reply: a request after a timed-out one must resolve once its reply is sent",
        );
        assert_eq!(
            fresh.payload(),
            b"re:fresh",
            "request_reply: a reply that arrived after its request timed out resolved the next \
             request; a late reply must be discarded, never handed to another request",
        );
        settle_reply(fresh).await;
    };
    let respond = async move {
        let late = expect_next(
            &mut *inbox,
            "request_reply responder, the request that times out",
        )
        .await;
        held_back
            .await
            .expect("request_reply: the requester reports the timeout");
        // Nobody waits on that reply address any more, so a transport may refuse the publish;
        // either way the reply must reach no other request.
        let _ = respond(publisher, &late, b"re:late".as_slice()).await;
        ack_or_unsupported(late, "request_reply responder, the request that timed out").await;
        let _ = late_sent.send(());

        let fresh = expect_next(
            &mut *inbox,
            "request_reply responder, the request after the timeout",
        )
        .await;
        respond(publisher, &fresh, b"re:fresh".as_slice())
            .await
            .expect("reply publish failed");
        ack_or_unsupported(
            fresh,
            "request_reply responder, the request after the timeout",
        )
        .await;
    };
    futures::join!(requests, respond);
}

/// Two requests in flight at once, whose replies come in the reverse of their arrival order: each
/// must resolve with the reply to itself, so a requester that hands out replies in arrival order,
/// or that shares one reply address between requests, is caught.
async fn concurrent_requests_get_their_own_replies<Req, Pub, S, M, E>(
    requester: &Req,
    publisher: &Pub,
    inbox: &mut S,
    subject: &str,
) where
    Req: RoundTrip,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let requests = async {
        let (alpha, beta) = within(
            async {
                futures::join!(
                    requester.round_trip(subject, b"alpha", DEFAULT_TIMEOUT),
                    requester.round_trip(subject, b"beta", DEFAULT_TIMEOUT),
                )
            },
            "request_reply: two concurrent requests",
        )
        .await;
        for (reply, expected) in [(alpha, b"re:alpha".as_slice()), (beta, b"re:beta")] {
            let reply = reply.expect(
                "request_reply: each of two concurrent requests must resolve once its reply is sent",
            );
            assert_eq!(
                reply.payload(),
                expected,
                "request_reply: two requests in flight at once must each resolve with the reply \
                 to itself",
            );
            settle_reply(reply).await;
        }
    };
    let respond = async {
        let first = expect_next(
            &mut *inbox,
            "request_reply responder, the first concurrent request",
        )
        .await;
        let second = expect_next(
            &mut *inbox,
            "request_reply responder, the second concurrent request",
        )
        .await;
        for request in [&second, &first] {
            let echoed = [b"re:".as_slice(), request.payload()].concat();
            respond(publisher, request, &echoed)
                .await
                .expect("reply publish failed");
        }
        ack_or_unsupported(
            first,
            "request_reply responder, the first concurrent request",
        )
        .await;
        ack_or_unsupported(
            second,
            "request_reply responder, the second concurrent request",
        )
        .await;
    };
    futures::join!(requests, respond);
}

/// Replies to `request` with `payload` at its `reply-to` address, echoing its correlation id when
/// the requester set one.
pub(super) async fn respond<Pub, M>(
    publisher: &Pub,
    request: &M,
    payload: &[u8],
) -> Result<(), Pub::Error>
where
    Pub: Publisher,
    M: Settle,
{
    let reply_to = request
        .headers()
        .reply_to()
        .expect("a request must carry a usable reply-to header")
        .to_owned();
    // Replies must at minimum go to the reply-to destination; the correlation id is echoed for
    // the requesters that match on it.
    let mut headers = HeaderMap::new();
    if let Some(correlation_id) = request.headers().correlation_id() {
        headers.insert("correlation-id", correlation_id.to_owned());
    }
    within(
        publisher.send(
            OutgoingMessage::new(&reply_to, payload).with_headers(headers),
            None,
            FromFramework::__VALUE,
        ),
        "request_reply: the responder's reply",
    )
    .await
    .map_err(PublishMessageError::into_error)
}

/// Settles a reply the way a caller that read it does. A reply is a delivery, and one left
/// unsettled may be handed back to whatever reads the reply subscription next. A transport with no
/// settlement for replies says so; the check asserts the reply, not its settlement.
pub(super) async fn settle_reply<M: Settle>(reply: M) {
    let _settled = within(reply.ack(), "request_reply: settling a reply").await;
}
