//! The round trips of a request: what holds for one that is sent and waited for in one go.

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
    Connected, FromFramework, HeaderMap, IncomingMessage, NoResponse, OutgoingMessage,
    PendingResponse, PublishMessageError, Publisher, Requester, SendBroker, Settle, Subscriber,
    SubscriptionSource,
};

/// Sends `payload` as a request to `subject`.
pub(super) async fn send<Req: Requester>(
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

/// Sends `payload` as a request to `subject` and waits `wait` for its response.
async fn round_trip<Req: Requester>(
    requester: &Req,
    subject: &str,
    payload: &[u8],
    wait: Duration,
) -> Result<<Req::Pending as PendingResponse>::Response, NoResponse<Req::Error>> {
    let pending = send(requester, subject, payload, Some(wait))
        .await
        .map_err(NoResponse::Failed)?;
    pending.wait().await
}

/// One request after another over one subscription, then the shutdown.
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
    Req: Requester + 'static,
    MkReq: Fn(&Connected<B>) -> Req,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
{
    let subject = unique_subject("conformance.requester");
    // Derived from the same run, so the "nobody responds" leg cannot collide with a responder
    // another run of this suite left listening.
    let silent_subject = format!("{subject}.void");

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
    let mut inbox = std::pin::pin!(responder.stream());

    let requester = requests_across_runtimes(requester, &publisher, &mut inbox, &subject).await;

    late_reply_resolves_no_later_request(&requester, &publisher, &mut inbox, &subject).await;
    concurrent_requests_get_their_own_replies(&requester, &publisher, &mut inbox, &subject).await;

    let without_response = within(
        round_trip(&requester, &silent_subject, b"ping", MISS_TIMEOUT),
        "requester: a request nobody responds to",
    )
    .await;
    assert!(
        without_response.is_err(),
        "a request nobody responds to must fail once its timeout elapses",
    );

    shutdown_within(connected, "requester").await;

    let after_shutdown = promptly(
        round_trip(
            &requester,
            &subject,
            b"ping",
            AFTER_SHUTDOWN_REQUEST_TIMEOUT,
        ),
        "requester: a request after shutdown",
    )
    .await;
    assert!(
        after_shutdown.is_err(),
        "requester: a request through a requester that outlived the shutdown resolved; it \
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
    Req: Requester + 'static,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let respond = async {
        // One request from another runtime, then one from this one.
        for label in [
            "requester responder, the request from another runtime",
            "requester responder, the request after that runtime stopped",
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
                round_trip(&requester, &first, b"ping", DEFAULT_TIMEOUT),
                "requester: the request from another runtime",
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
            round_trip(&requester, subject, b"ping", DEFAULT_TIMEOUT),
            "requester: the request after that runtime stopped",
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
    Req: Requester,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let (timed_out, held_back) = oneshot::channel::<()>();
    let (late_sent, late_out) = oneshot::channel::<()>();

    let requests = async move {
        let late = within(
            round_trip(requester, subject, b"late", MISS_TIMEOUT),
            "requester: the request that times out",
        )
        .await;
        assert!(
            late.is_err(),
            "requester: the responder held its reply back past the request's timeout, so the \
             request must fail once {MISS_TIMEOUT:?} elapse",
        );
        let _ = timed_out.send(());
        late_out
            .await
            .expect("requester: the responder sends the late reply before the next request");
        let fresh = within(
            round_trip(requester, subject, b"fresh", DEFAULT_TIMEOUT),
            "requester: the request after the timeout",
        )
        .await
        .expect("requester: a request after a timed-out one must resolve once its reply is sent");
        assert_eq!(
            fresh.payload(),
            b"re:fresh",
            "requester: a reply that arrived after its request timed out resolved the next \
             request; a late reply must be discarded, never handed to another request",
        );
        settle_reply(fresh).await;
    };
    let respond = async move {
        let late = expect_next(
            &mut *inbox,
            "requester responder, the request that times out",
        )
        .await;
        held_back
            .await
            .expect("requester: the requester reports the timeout");
        // Nobody waits on that reply address any more, so a transport may refuse the publish;
        // either way the reply must reach no other request.
        let _ = respond(publisher, &late, b"re:late".as_slice()).await;
        ack_or_unsupported(late, "requester responder, the request that timed out").await;
        let _ = late_sent.send(());

        let fresh = expect_next(
            &mut *inbox,
            "requester responder, the request after the timeout",
        )
        .await;
        respond(publisher, &fresh, b"re:fresh".as_slice())
            .await
            .expect("reply publish failed");
        ack_or_unsupported(fresh, "requester responder, the request after the timeout").await;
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
    Req: Requester,
    Pub: Publisher,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle,
    E: fmt::Debug,
{
    let requests = async {
        let (alpha, beta) = within(
            async {
                futures::join!(
                    round_trip(requester, subject, b"alpha", DEFAULT_TIMEOUT),
                    round_trip(requester, subject, b"beta", DEFAULT_TIMEOUT),
                )
            },
            "requester: two concurrent requests",
        )
        .await;
        for (reply, expected) in [(alpha, b"re:alpha".as_slice()), (beta, b"re:beta")] {
            let reply = reply.expect(
                "requester: each of two concurrent requests must resolve once its reply is sent",
            );
            assert_eq!(
                reply.payload(),
                expected,
                "requester: two requests in flight at once must each resolve with the reply \
                 to itself",
            );
            settle_reply(reply).await;
        }
    };
    let respond = async {
        let first = expect_next(
            &mut *inbox,
            "requester responder, the first concurrent request",
        )
        .await;
        let second = expect_next(
            &mut *inbox,
            "requester responder, the second concurrent request",
        )
        .await;
        for request in [&second, &first] {
            let echoed = [b"re:".as_slice(), request.payload()].concat();
            respond(publisher, request, &echoed)
                .await
                .expect("reply publish failed");
        }
        ack_or_unsupported(first, "requester responder, the first concurrent request").await;
        ack_or_unsupported(second, "requester responder, the second concurrent request").await;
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
        "requester: the responder's reply",
    )
    .await
    .map_err(PublishMessageError::into_error)
}

/// Settles a reply the way a caller that read it does. A reply is a delivery, and one left
/// unsettled may be handed back to whatever reads the reply subscription next. A transport with no
/// settlement for replies says so; the check asserts the reply, not its settlement.
pub(super) async fn settle_reply<M: Settle>(reply: M) {
    let _settled = within(reply.ack(), "requester: settling a reply").await;
}
