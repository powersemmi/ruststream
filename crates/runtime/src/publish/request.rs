//! A question and its answer: the second way to end the message builder.
//!
//! `.request()` sends the message as a question and gives the sent question back;
//! [`SentRequest::response`] waits for its answer. The question travels the path a publish
//! travels, codec, headers, transforms and layers included, and ends in the broker's
//! [`Requester::send_request`].

// The shared body serves the local contract, whose futures carry no Send.
#![allow(clippy::future_not_send)]

use core::any::type_name;
use core::error::Error as StdError;
use core::fmt;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;

use pin_project_lite::pin_project;
use ruststream_core::diag::warn;
use ruststream_core::{Handover, MaybeSend};
use serde::de::DeserializeOwned;
use thiserror::Error;

use super::PublishError;
use super::placed::SharedPlaces;
use super::sink::{CallCodec, KeepsPlaces, KeptPlaces, PublishCodec, PublishSink, UnnamedCodec};
use crate::codec::{ActiveCodec as Codec, CodecError, decode_error};
use crate::handle::{Deserialized, Input, Solo, SoloDeserialized, SoloSet};
use crate::in_messages::InMessages;
#[cfg(feature = "testing")]
use crate::testing::coordinator::{QuestionHold, asking};
use crate::{
    AckError, FromFramework, IncomingMessage, NoResponse, OutgoingFor, PendingResponse,
    PublishMessageError, PublishOutcome, Publisher, Requester, Settle,
};

/// Declares the type of the answer to a message: what makes the message a question.
///
/// `#[derive(Outgoing)]` implements it from `#[outgoing(response = Quote)]`, and the message
/// builder then ends in [`request`](super::PublishBuilder::request) as well as in `publish`. The
/// answer is read by the rules of a handler's input: a `serde` type through the codec the
/// question was encoded with, a [`Deserialized`] type from the bytes themselves, an
/// [`InMessages`] enum by its own rule.
///
/// # Examples
///
/// ```
/// use ruststream::prelude::*;
/// use serde::Deserialize;
///
/// struct Ask {
///     id: u64,
/// }
///
/// #[derive(Deserialize)]
/// struct Quote {
///     price: u64,
/// }
///
/// // What `#[derive(Outgoing)]` + `#[outgoing(response = Quote)]` generates:
/// impl MessageResponse for Ask {
///     type Response = Quote;
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` declares no response, so it is not a question",
    note = "name the type of the answer on the message: `#[outgoing(response = Quote)]`; a \
            message nothing answers leaves with `.publish()`"
)]
pub trait MessageResponse {
    /// The answer: a type a handler could take as its input and that owns what it reads.
    type Response: Input;
}

/// A sink that can also ask: the publisher under it is a [`Requester`].
///
/// You never implement it. A broker implements [`Requester`], which is what makes its publisher
/// one.
#[diagnostic::on_unimplemented(
    message = "the publisher of this chain cannot ask a question",
    label = "this publisher only publishes",
    note = "`.request()` goes out through a publisher that waits for answers, on a slot bounded \
            `Out<impl Requester, _>`; a transaction only publishes"
)]
pub trait RequestSink: PublishSink {
    /// What waits for the answer.
    type Pending: PendingResponse<Error = Self::Error> + 'static;

    /// Sends one question into the sink.
    ///
    /// # Errors
    ///
    /// Returns the broker's error when it did not take the question.
    #[doc(hidden)]
    fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
    ) -> impl Future<Output = Result<Self::Pending, Self::Error>> + MaybeSend;
}

// The bound that failed is on the publisher, and `Requester` says what to do about it.
#[diagnostic::do_not_recommend]
impl<P: Requester> RequestSink for &P {
    type Pending = P::Pending;

    fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
    ) -> impl Future<Output = Result<Self::Pending, Self::Error>> + MaybeSend {
        (**self).send_request(msg, options, timeout, FromFramework::__VALUE)
    }
}

#[diagnostic::do_not_recommend]
impl<P: Requester + KeepsPlaces> RequestSink for KeptPlaces<'_, P> {
    type Pending = P::Pending;

    fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
    ) -> impl Future<Output = Result<Self::Pending, Self::Error>> + MaybeSend {
        self.0
            .send_request(msg, options, timeout, FromFramework::__VALUE)
    }
}

#[diagnostic::do_not_recommend]
impl<P: Requester, const N: usize> RequestSink for SharedPlaces<'_, P, N> {
    type Pending = P::Pending;

    fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
    ) -> impl Future<Output = Result<Self::Pending, Self::Error>> + MaybeSend {
        self.publisher()
            .send_request(msg, options, timeout, FromFramework::__VALUE)
    }
}

/// How long one question waits, as the builder carries it: the policy's own time until
/// [`timeout`](super::PublishBuilder::timeout) names another. Machinery; never named in user code.
#[doc(hidden)]
pub trait Patience {
    /// The time the call named, if it named one.
    fn timeout(&self) -> Option<Duration>;
}

impl Patience for () {
    fn timeout(&self) -> Option<Duration> {
        None
    }
}

/// The time one question waits for its answer, named at the call.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Within(pub(crate) Duration);

impl Patience for Within {
    fn timeout(&self) -> Option<Duration> {
        Some(self.0)
    }
}

/// A message on its way out with no waiting time named on it, which is what a publish takes: a
/// publish waits for no answer.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`.timeout(..)` says how long a question waits for its answer, and a publish waits \
               for none",
    note = "end the chain with `.request()`, or leave the step out"
)]
pub trait WaitsForNothing {}

impl WaitsForNothing for () {}

/// The codec position of a question, as the sent question keeps it: a value of its own rather than
/// the borrow of the slot's, so the sent question outlives the statement that sent it. Machinery;
/// never named in user code.
///
/// The copy is the codec's own clone: nothing for the built-in codecs, which hold no state, and a
/// count for one that shares a cache.
#[doc(hidden)]
pub trait CarriedCodec {
    /// The position the sent question keeps.
    type Carried;

    /// The value it keeps.
    fn carried(self) -> Self::Carried;
}

impl<C: Clone> CarriedCodec for &C {
    type Carried = CallCodec<C>;

    fn carried(self) -> CallCodec<C> {
        CallCodec(self.clone())
    }
}

impl<C> CarriedCodec for CallCodec<C> {
    type Carried = Self;

    fn carried(self) -> Self {
        self
    }
}

impl CarriedCodec for UnnamedCodec {
    type Carried = Self;

    fn carried(self) -> Self {
        self
    }
}

/// How one axis reads an answer into an owned `T`, with the codec position of the question.
/// Machinery behind [`ResponseModel`]; never named in user code.
#[doc(hidden)]
pub trait ResponseLane<T, Enc> {
    /// Reads one answer.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when the answer does not read as `T`.
    fn read<M: IncomingMessage>(codec: &Enc, answer: &M) -> Result<T, CodecError>;
}

impl<T: DeserializeOwned, Enc: PublishCodec> ResponseLane<T, Enc> for Solo<T> {
    fn read<M: IncomingMessage>(codec: &Enc, answer: &M) -> Result<T, CodecError> {
        codec.codec().decode(answer.payload())
    }
}

impl<S, Enc> ResponseLane<S, Enc> for SoloSet<S>
where
    Enc: PublishCodec,
    S: InMessages<Enc::Codec>,
{
    fn read<M: IncomingMessage>(codec: &Enc, answer: &M) -> Result<S, CodecError> {
        <S as InMessages<Enc::Codec>>::decode(codec.codec(), answer)
    }
}

// The answer outlives the delivery it came in, so only an owning construction fits; no codec is
// asked for.
impl<F, Enc> ResponseLane<F, Enc> for SoloDeserialized<F>
where
    F: for<'p> Deserialized<Output<'p> = F>,
{
    fn read<M: IncomingMessage>(_codec: &Enc, answer: &M) -> Result<F, CodecError> {
        F::from_payload(answer.payload()).map_err(decode_error)
    }
}

/// A type an answer reads into, given the codec position `Enc` of the question.
///
/// You never implement it: a `serde::Deserialize` type, a [`Deserialized`] one that owns what it
/// constructs and an [`InMessages`] enum all are.
#[diagnostic::on_unimplemented(
    message = "an answer cannot be read into `{Self}`",
    note = "a response is a `serde::Deserialize` type (the codec of the question decodes it), a \
            `#[derive(Deserialized)]` type that owns its bytes, or a `#[derive(InMessages)]` enum"
)]
pub trait ResponseModel<Enc>: Sized {
    /// Reads one answer.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when the answer does not read as this type.
    #[doc(hidden)]
    fn read<M: IncomingMessage>(codec: &Enc, answer: &M) -> Result<Self, CodecError>;
}

#[diagnostic::do_not_recommend]
impl<T, Enc> ResponseModel<Enc> for T
where
    T: Input,
    T::Axis: ResponseLane<T, Enc>,
{
    fn read<M: IncomingMessage>(codec: &Enc, answer: &M) -> Result<Self, CodecError> {
        <T::Axis as ResponseLane<T, Enc>>::read(codec, answer)
    }
}

/// The error of a question, by the step that failed.
///
/// `E` is the publisher's own error, as in [`PublishError`].
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use ruststream::runtime::RequestError;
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
/// #[outgoing(name = "quotes.ask", response = Quote)]
/// struct Ask {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Ask)]
/// struct Pricing;
///
/// #[subscriber("orders")]
/// async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
///     match pricing.message(&Ask { id: order.id }).request().response().await {
///         Ok(quote) => {
///             tracing::info!(order.id, quote.price, "priced");
///             HandlerOutcome::ack()
///         }
///         // Nobody answered: the pricing service may be back by the next attempt.
///         Err(RequestError::NotSent(_) | RequestError::TimedOut) => HandlerOutcome::retry(),
///         // The answer is not a quote, and asking again brings the same one.
///         Err(_) => HandlerOutcome::drop(),
///     }
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RequestError<E> {
    /// The question was not sent: it did not encode, or the broker did not take it.
    #[error("the question was not sent: {0}")]
    NotSent(#[source] PublishError<E>),
    /// The question was sent, and no answer came in time.
    #[error("no response came in time")]
    TimedOut,
    /// The question was sent, and the broker failed before an answer came.
    #[error("the broker failed before a response came: {0}")]
    Failed(#[source] E),
    /// The answer came, and it does not read as the response type.
    #[error("the response does not decode: {0}")]
    Decode(#[source] CodecError),
}

impl<E> From<NoResponse<E>> for RequestError<E> {
    fn from(err: NoResponse<E>) -> Self {
        match err {
            NoResponse::Failed(source) => Self::Failed(source),
            // Every other reason is the absence of an answer.
            _ => Self::TimedOut,
        }
    }
}

/// What sending a question comes to, on one sink with one codec position.
pub(super) type Asked<Sink, Question, Enc> = Result<
    SentRequest<
        <Sink as RequestSink>::Pending,
        <Question as MessageResponse>::Response,
        <Enc as CarriedCodec>::Carried,
    >,
    RequestError<<Sink as PublishSink>::Error>,
>;

pin_project! {
    /// A question on its way out: what [`request`](super::PublishBuilder::request) returns.
    ///
    /// Awaiting it sends the question and gives the [`SentRequest`] back.
    /// [`response`](Self::response) sends the question and waits for the answer. Nothing is sent
    /// before one of the two is awaited.
    ///
    /// # Examples
    ///
    /// See [`request`](super::PublishBuilder::request).
    #[must_use = "a question is sent when it is awaited, or when its response() is"]
    pub struct Request<Sending> {
        #[pin]
        sending: Sending,
    }
}

impl<Sending> Request<Sending> {
    /// The question that `sending` sends. Machinery: the generated address builders wrap theirs.
    #[doc(hidden)]
    pub const fn new(sending: Sending) -> Self {
        Self { sending }
    }
}

impl<Sending: Future> Future for Request<Sending> {
    type Output = Sending::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().sending.poll(cx)
    }
}

impl<Sending> fmt::Debug for Request<Sending> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request").finish_non_exhaustive()
    }
}

impl<Sending> Request<Sending> {
    /// Sends the question and waits for its answer.
    ///
    /// The same as awaiting the question and then [`SentRequest::response`].
    ///
    /// # Cancel safety
    ///
    /// Dropping the future may leave the question sent; its answer is then given up.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError`], which says which step failed.
    // The bounds sit on the method: on the block, a question that does not compile is reported a
    // second time as a missing method.
    pub async fn response<Pending, Response, Enc, E>(self) -> Result<Response, RequestError<E>>
    where
        Sending: Future<Output = Result<SentRequest<Pending, Response, Enc>, RequestError<E>>>,
        Pending: PendingResponse<Error = E>,
        Response: ResponseModel<Enc>,
    {
        self.sending.await?.response().await
    }
}

/// A question that is sent, waiting for its answer.
///
/// An answer that comes while the service is busy with something else waits here. Dropping the
/// value gives the answer up.
///
/// # Examples
///
/// See [`request`](super::PublishBuilder::request).
#[must_use = "dropping a sent question gives its answer up: await response()"]
pub struct SentRequest<Pending, Response, Enc> {
    pending: Pending,
    codec: Enc,
    _response: PhantomData<fn() -> Response>,
}

impl<Pending, Response, Enc> SentRequest<Pending, Response, Enc> {
    pub(super) const fn new(pending: Pending, codec: Enc) -> Self {
        Self {
            pending,
            codec,
            _response: PhantomData,
        }
    }
}

impl<Pending, Response, Enc> fmt::Debug for SentRequest<Pending, Response, Enc> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SentRequest").finish_non_exhaustive()
    }
}

impl<Pending, Response, Enc> SentRequest<Pending, Response, Enc>
where
    Pending: PendingResponse,
    Response: ResponseModel<Enc>,
{
    /// Waits for the answer and reads it.
    ///
    /// The time the question waits counts from its sending, so work done in between is part of
    /// it. The answer is settled here: acknowledged when it reads, dropped when it does not.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives the answer up.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::TimedOut`] when no answer came in time,
    /// [`RequestError::Failed`] when the broker failed while the question waited, and
    /// [`RequestError::Decode`] when the answer does not read as the response type.
    pub async fn response(self) -> Result<Response, RequestError<Pending::Error>> {
        let answer = self.pending.wait().await?;
        let read = Response::read(&self.codec, &answer);
        settle::<Response, _>(answer, read.is_ok()).await;
        read.map_err(RequestError::Decode)
    }
}

/// Settles one answer. The service has it either way, so a broker that refuses the settlement is
/// a warning and not the question's error.
async fn settle<Response, M: Settle>(answer: M, read: bool) {
    let settled = if read {
        answer.ack().await
    } else {
        answer.nack(false).await
    };
    match settled {
        // An inbox that takes no acknowledgement has nothing to settle.
        Ok(()) | Err(AckError::Unsupported) => {}
        Err(error) => warn!(
            target: "ruststream::publish",
            response = type_name::<Response>(),
            error = %error,
            "the broker did not take the settlement of a response",
        ),
    }
}

/// A question sent through a slot, as its publish path hands it back.
pub(crate) struct Sent<Pending> {
    pending: Pending,
    /// The harness's count of the question.
    #[cfg(feature = "testing")]
    hold: Option<QuestionHold>,
}

/// The leaf a question gives a slot's publish path: a publisher whose send asks.
///
/// A path (transforms, publish layers) ends in a publish and returns no value, so the question
/// ends in this publisher, and what waits for the answer is left in `sent`.
pub(crate) struct Asking<'a, P: Requester> {
    publisher: &'a P,
    timeout: Option<Duration>,
    sent: &'a Handover<Sent<P::Pending>>,
}

impl<'a, P: Requester> Asking<'a, P> {
    pub(crate) const fn new(
        publisher: &'a P,
        timeout: Option<Duration>,
        sent: &'a Handover<Sent<P::Pending>>,
    ) -> Self {
        Self {
            publisher,
            timeout,
            sent,
        }
    }
}

impl<P: Requester> Clone for Asking<'_, P> {
    fn clone(&self) -> Self {
        Self::new(self.publisher, self.timeout, self.sent)
    }
}

impl<P: Requester> Publisher for Asking<'_, P> {
    type Payload = P::Payload;
    type Error = P::Error;
    type Options = P::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        #[cfg(feature = "testing")]
        let hold = asking();
        let pending = self
            .publisher
            .send_request(msg, options, self.timeout, by)
            .await
            .map_err(PublishMessageError::new)?;
        #[cfg(feature = "testing")]
        let hold = hold.map(|hold| hold.within(pending.time_left()));
        self.sent.put(Sent {
            pending,
            #[cfg(feature = "testing")]
            hold,
        });
        Ok(())
    }
}

/// What waits for the answer to a question asked through a slot: the broker's own, reporting its
/// failure in the error type of the slot's publish path. Machinery; never named in user code.
#[doc(hidden)]
pub struct SlotPending<Pending: PendingResponse, Error> {
    sent: Sent<Pending>,
    // The path's own conversion. It is called only where the broker failed.
    report: fn(Pending::Error) -> Error,
}

impl<Pending: PendingResponse, Error> SlotPending<Pending, Error> {
    pub(crate) const fn new(sent: Sent<Pending>, report: fn(Pending::Error) -> Error) -> Self {
        Self { sent, report }
    }
}

impl<Pending: PendingResponse, Error> fmt::Debug for SlotPending<Pending, Error> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotPending").finish_non_exhaustive()
    }
}

impl<Pending, Error> PendingResponse for SlotPending<Pending, Error>
where
    Pending: PendingResponse,
    Error: StdError + Send + Sync + 'static,
{
    type Response = Pending::Response;
    type Error = Error;

    async fn wait(self) -> Result<Self::Response, NoResponse<Self::Error>> {
        let answer = self.sent.pending.wait().await;
        // The question counts as work in progress until its answer is here.
        #[cfg(feature = "testing")]
        drop(self.sent.hold);
        answer.map_err(|err| match err {
            NoResponse::Failed(source) => NoResponse::Failed((self.report)(source)),
            _ => NoResponse::TimedOut,
        })
    }

    fn time_left(&self) -> Duration {
        self.sent.pending.time_left()
    }
}

/// The error of a question a publish layer did not pass on: the layer reported success, and
/// nothing was sent.
#[derive(Debug, Clone, Copy, Error)]
#[error("a publish layer did not pass the question on to the broker")]
pub(crate) struct Withheld;
