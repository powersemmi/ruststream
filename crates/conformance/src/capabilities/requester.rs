//! The suite of a broker that asks questions.

use std::fmt;
use std::time::Duration;

use futures::Stream;
use tokio::time::{Instant, sleep};

use super::request_reply::{RoundTrip, answer, round_trips, settle_reply};
use super::{DEFAULT_TIMEOUT, MISS_TIMEOUT, ack_or_unsupported, promptly, within};
use crate::harness::expect_next;
use crate::helpers::unique_subject;
use crate::lifecycle::shutdown_within;
use ruststream_core::{
    Connected, FromFramework, IncomingMessage, NoResponse, OutgoingMessage, PendingResponse,
    Publisher, Requester, SendBroker, Settle, Subscriber, SubscriptionSource,
};

/// How long the question waits whose waiting starts late.
const LATE_WAIT: Duration = Duration::from_secs(1);

/// A question sent and waited for in one go.
struct InTwoSteps<Req>(Req);

impl<Req: Requester> RoundTrip for InTwoSteps<Req> {
    type Reply = <Req::Pending as PendingResponse>::Response;

    async fn ask(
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

/// Sends `payload` as a question to `subject`.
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
/// Everything [`request_reply`](super::request_reply) checks holds for a question that is sent and
/// waited for: the answer reaches the question it belongs to, with two in flight at once and after
/// one that timed out, whatever runtime asked, and a question after the shutdown is refused at
/// once. On top of it:
///
/// * the question is with the responder once the sending is done, before anybody waits;
/// * an answer that comes before the wait is kept, past the time of the question too;
/// * the time counts from the sending, and [`time_left`](PendingResponse::time_left) says what is
///   left of it;
/// * a question nobody answers ends in [`NoResponse::TimedOut`], and not in the broker's own error;
/// * a dropped question gives its answer up: the late answer reaches no other question.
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
    let unanswered = format!("{subject}.void");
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
        early_answer_is_kept(&requester, &publisher, &mut inbox, &subject).await;
        dropped_question_gives_its_answer_up(&requester, &publisher, &mut inbox, &subject).await;
    }
    time_counts_from_the_sending(&requester, &unanswered).await;
    shutdown_within(connected, "requester").await;
}

/// The responder has the question and answers it before the asker waits, and the asker comes back
/// for the answer once the time of the question is over.
async fn early_answer_is_kept<Req, Pub, S, M, E>(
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
        "requester: sending the question answered early",
    )
    .await
    .expect("requester: a question must be sent");
    // Nobody waits yet: a requester that sends on the first wait never gets here.
    let question = expect_next(
        &mut *inbox,
        "requester: the question must be with the responder once it is sent, before anybody \
         waits for its answer",
    )
    .await;
    answer(publisher, &question, b"re:early")
        .await
        .expect("answer publish failed");
    ack_or_unsupported(question, "requester responder, the question answered early").await;

    // Past the time of the question, and long enough for the answer to have crossed the wire.
    sleep(LATE_WAIT + MISS_TIMEOUT).await;
    let answer = within(
        pending.wait(),
        "requester: waiting for an answer that is here",
    )
    .await
    .unwrap_or_else(|err| {
        panic!(
            "requester: an answer that came in time, before anybody waited for it, must be kept \
             for the one who asked; got: {err}"
        )
    });
    assert_eq!(
        answer.payload(),
        b"re:early",
        "requester: the answer must carry the responder's payload",
    );
    settle_reply(answer).await;
}

/// A question is dropped, its answer comes anyway, and the next question gets its own.
async fn dropped_question_gives_its_answer_up<Req, Pub, S, M, E>(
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
        "requester: sending the question that is dropped",
    )
    .await
    .expect("requester: a question must be sent");
    let question = expect_next(&mut *inbox, "requester: the question that is dropped").await;
    drop(dropped);
    // Nobody waits on that address any more, so a transport may refuse the publish; either way
    // the answer must reach no other question.
    let _ = answer(publisher, &question, b"re:dropped").await;
    ack_or_unsupported(
        question,
        "requester responder, the question that is dropped",
    )
    .await;

    // The policy says how long this one waits.
    let next = within(
        send(requester, subject, b"next", None),
        "requester: sending the question after the dropped one",
    )
    .await
    .expect("requester: a question must be sent");
    let question = expect_next(&mut *inbox, "requester: the question after the dropped one").await;
    answer(publisher, &question, b"re:next")
        .await
        .expect("answer publish failed");
    ack_or_unsupported(
        question,
        "requester responder, the question after the dropped one",
    )
    .await;
    let answer = within(
        next.wait(),
        "requester: the answer to the question after the dropped one",
    )
    .await
    .unwrap_or_else(|err| {
        panic!("requester: a question after a dropped one must be answered; got: {err}")
    });
    assert_eq!(
        answer.payload(),
        b"re:next",
        "requester: the answer to a dropped question was handed to the next one; it must be \
         given up with the question",
    );
    settle_reply(answer).await;
}

/// The asker starts to wait when the time of the question is already over: the wait ends at once.
async fn time_counts_from_the_sending<Req: Requester>(requester: &Req, unanswered: &str) {
    let pending = within(
        send(requester, unanswered, b"void", Some(LATE_WAIT)),
        "requester: sending a question nobody answers",
    )
    .await;
    // A transport that knows nobody listens may say so at once.
    let Ok(pending) = pending else { return };
    let left = pending.time_left();
    assert!(
        left <= LATE_WAIT,
        "requester: a question just sent says it has {left:?} left of {LATE_WAIT:?}",
    );
    sleep(LATE_WAIT).await;
    assert_eq!(
        pending.time_left(),
        Duration::ZERO,
        "requester: the time of the question is over, and it must have none left",
    );
    let waiting = Instant::now();
    match promptly(pending.wait(), "requester: a wait that starts too late").await {
        Err(NoResponse::TimedOut) => {}
        // The broker told the asker that nobody listens.
        Err(NoResponse::Failed(_)) => return,
        Err(err) => panic!("requester: a question nobody answers must time out; got: {err}"),
        Ok(_) => panic!("requester: a question nobody answers got an answer"),
    }
    let waited = waiting.elapsed();
    assert!(
        waited < LATE_WAIT / 2,
        "requester: the time counts from the sending, so a wait that starts once it is over ends \
         at once; this one took {waited:?}",
    );
}
