//! A request and its response: the second way to end the message builder.
//!
//! `.request()` sends the message as a request and gives the sent request back;
//! [`SentRequest::response`] waits for the response. The request travels the path a publish
//! travels, codec, headers, transforms and layers included, and ends in the broker's
//! [`Requester::send_request`].

// The shared body serves the local contract, whose futures carry no Send.
#![allow(clippy::future_not_send)]

use core::any::type_name;
use core::error::Error as StdError;
use core::fmt;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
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
use crate::handle::{Deserialized, Input, SlotEncoding, Solo, SoloDeserialized, SoloSet};
use crate::in_messages::InMessages;
use crate::slot::{OutSlot, SlotPublisher};
#[cfg(feature = "testing")]
use crate::testing::coordinator::{RequestHold, hold_request};
use crate::{
    AckError, FromFramework, HeaderSet, IncomingMessage, NoResponse, OutgoingFor, PendingResponse,
    PublishMessageError, PublishOutcome, Publisher, Requester, Settle,
};

/// Declares the type of the response to a message: what makes the message a request.
///
/// `#[derive(Outgoing)]` implements it from `#[outgoing(response = Quote)]`, and the message
/// builder then ends in [`request`](super::PublishBuilder::request) as well as in `publish`. The
/// response is read by the rules of a handler's input: a `serde` type through the codec the
/// request was encoded with, a [`Deserialized`] type from the bytes themselves, an
/// [`InMessages`] enum by its own rule.
///
/// # Examples
///
/// ```
/// use ruststream::prelude::*;
/// use serde::Deserialize;
///
/// struct QuoteRequest {
///     id: u64,
/// }
///
/// #[derive(Deserialize)]
/// struct Quote {
///     price: u64,
/// }
///
/// // What `#[derive(Outgoing)]` + `#[outgoing(response = Quote)]` generates:
/// impl MessageResponse for QuoteRequest {
///     type Response = Quote;
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` declares no response, so it is not a request",
    note = "name the type of the response on the message: `#[outgoing(response = Quote)]`; a \
            message nothing responds to leaves with `.publish()`"
)]
pub trait MessageResponse {
    /// The response: a type a handler could take as its input and that owns what it reads.
    type Response: Input;
}

/// A sink that also sends requests: the publisher under it is a [`Requester`].
///
/// You never implement it. A broker implements [`Requester`], which is what makes its publisher
/// one.
#[diagnostic::on_unimplemented(
    message = "the publisher of this chain cannot send a request",
    label = "this publisher only publishes",
    note = "`.request()` goes out through a publisher that waits for responses, on a slot bounded \
            `Out<impl Requester, _>`; a transaction only publishes"
)]
pub trait RequestSink: PublishSink {
    /// What waits for the response.
    type Pending: PendingResponse<Error = Self::Error> + 'static;

    /// What reads the response to a request whose codec position is `Enc`.
    #[doc(hidden)]
    type Reader<Enc: CarriedCodec>;

    /// The reader itself.
    #[doc(hidden)]
    fn reader<Enc: CarriedCodec>(&self, codec: Enc) -> Self::Reader<Enc>;

    /// Sends one request into the sink.
    ///
    /// # Errors
    ///
    /// Returns the broker's error when it did not take the request.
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
    // A publisher that no mount site wired: the codec of the request reads its response.
    type Reader<Enc: CarriedCodec> = Enc::Carried;

    fn reader<Enc: CarriedCodec>(&self, codec: Enc) -> Enc::Carried {
        codec.carried()
    }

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
impl<P: Requester + KeepsPlaces + ReadsResponses> RequestSink for KeptPlaces<'_, P> {
    type Pending = P::Pending;
    type Reader<Enc: CarriedCodec> = Enc::CarriedOver<P>;

    fn reader<Enc: CarriedCodec>(&self, codec: Enc) -> Enc::CarriedOver<P> {
        codec.carried_over(self.0)
    }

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
    type Reader<Enc: CarriedCodec> = Enc::Carried;

    fn reader<Enc: CarriedCodec>(&self, codec: Enc) -> Enc::Carried {
        codec.carried()
    }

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

/// How long one request waits, as the builder carries it: the policy's own time until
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

/// The time one request waits for its response, named at the call.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Within(pub(crate) Duration);

impl Patience for Within {
    fn timeout(&self) -> Option<Duration> {
        Some(self.0)
    }
}

/// A message on its way out with no waiting time named on it, which is what a publish takes: a
/// publish waits for no response.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`.timeout(..)` says how long a request waits for its response, and a publish waits \
               for none",
    note = "end the chain with `.request()`, or leave the step out"
)]
pub trait WaitsForNothing {}

impl WaitsForNothing for () {}

/// The codec position of a request, as the sent request keeps it: a value of its own rather than
/// the borrow of the slot's, so the sent request outlives the statement that sent it. Machinery;
/// never named in user code.
///
/// The copy is the codec's own clone: nothing for the built-in codecs, which hold no state, and a
/// count for one that shares a cache.
#[doc(hidden)]
pub trait CarriedCodec {
    /// The position the sent request keeps.
    type Carried;

    /// The value it keeps.
    fn carried(self) -> Self::Carried;

    /// The position it keeps when it is sent through a slot, whose mount site may have named a
    /// codec for the responses.
    type CarriedOver<Slot: ReadsResponses>;

    /// That value.
    fn carried_over<Slot: ReadsResponses>(self, slot: &Slot) -> Self::CarriedOver<Slot>;
}

// The slot's own position: the slot says what reads the responses.
impl<C: Clone> CarriedCodec for &C {
    type Carried = CallCodec<C>;

    fn carried(self) -> CallCodec<C> {
        CallCodec(self.clone())
    }

    type CarriedOver<Slot: ReadsResponses> = CallCodec<Slot::ResponseCodec>;

    fn carried_over<Slot: ReadsResponses>(self, slot: &Slot) -> CallCodec<Slot::ResponseCodec> {
        CallCodec(slot.response_codec().clone())
    }
}

// Named at the call for the request: a response codec the mount site named still stands.
impl<C: Codec + 'static> CarriedCodec for CallCodec<C> {
    type Carried = Self;

    fn carried(self) -> Self {
        self
    }

    type CarriedOver<Slot: ReadsResponses> = CallCodec<Slot::ResponseOver<C>>;

    fn carried_over<Slot: ReadsResponses>(self, slot: &Slot) -> CallCodec<Slot::ResponseOver<C>> {
        CallCodec(slot.response_over(self.0))
    }
}

impl CarriedCodec for UnnamedCodec {
    type Carried = Self;

    fn carried(self) -> Self {
        self
    }

    type CarriedOver<Slot: ReadsResponses> = Self;

    fn carried_over<Slot: ReadsResponses>(self, _slot: &Slot) -> Self {
        self
    }
}

/// A slot, as a request sent through it finds the codec of its responses.
///
/// You never implement it: a [`Slot`](crate::Slot) is one. A hand-written body names the codec
/// with [`OutEntry::ResponseCodec`](crate::OutEntry::ResponseCodec).
pub trait ReadsResponses {
    /// What reads the responses: the codec `.response_codec(..)` names at the mount site, and the
    /// slot's own when it names none.
    type ResponseCodec: SlotEncoding;

    /// The codec itself.
    fn response_codec(&self) -> &Self::ResponseCodec;

    /// What reads the response to a request the call encodes with `RequestCodec`: the
    /// codec `.response_codec(..)` names, and `RequestCodec` when it names none.
    #[doc(hidden)]
    type ResponseOver<RequestCodec: Codec + 'static>: Codec + 'static;

    /// The codec itself.
    #[doc(hidden)]
    fn response_over<RequestCodec: Codec + 'static>(
        &self,
        codec: RequestCodec,
    ) -> Self::ResponseOver<RequestCodec>;
}

/// How one axis reads a response into an owned `T`, with the codec position of the request.
/// Machinery behind [`ResponseModel`]; never named in user code.
#[doc(hidden)]
pub trait ResponseLane<T, Enc> {
    /// Reads one response.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when the response does not read as `T`.
    fn read<M: IncomingMessage>(codec: &Enc, response: &M) -> Result<T, CodecError>;
}

impl<T: DeserializeOwned, Enc: PublishCodec> ResponseLane<T, Enc> for Solo<T> {
    fn read<M: IncomingMessage>(codec: &Enc, response: &M) -> Result<T, CodecError> {
        codec.codec().decode(response.payload())
    }
}

impl<S, Enc> ResponseLane<S, Enc> for SoloSet<S>
where
    Enc: PublishCodec,
    S: InMessages<Enc::Codec>,
{
    fn read<M: IncomingMessage>(codec: &Enc, response: &M) -> Result<S, CodecError> {
        <S as InMessages<Enc::Codec>>::decode(codec.codec(), response)
    }
}

// The response outlives the delivery it came in, so only an owning construction fits; it takes
// no codec.
impl<F, Enc> ResponseLane<F, Enc> for SoloDeserialized<F>
where
    F: for<'p> Deserialized<Output<'p> = F>,
{
    fn read<M: IncomingMessage>(_codec: &Enc, response: &M) -> Result<F, CodecError> {
        F::from_payload(response.payload()).map_err(decode_error)
    }
}

/// A type a response reads into, given the codec position `Enc` of the request.
///
/// You never implement it: a `serde::Deserialize` type, a [`Deserialized`] one that owns what it
/// constructs and an [`InMessages`] enum all are.
#[diagnostic::on_unimplemented(
    message = "a response cannot be read into `{Self}`",
    note = "a response is a `serde::Deserialize` type (the codec of the request decodes it), a \
            `#[derive(Deserialized)]` type that owns its bytes, or a `#[derive(InMessages)]` enum",
    note = "a set declared `by_codec` is read by a codec whose frames name its variants, so the \
            handler says which one: `Out<impl Requester<Registry>, _>` for the slot, or \
            `.request().codec(Registry)` for one request"
)]
pub trait ResponseModel<Enc>: Sized {
    /// Reads one response.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when the response does not read as this type.
    #[doc(hidden)]
    fn read<M: IncomingMessage>(codec: &Enc, response: &M) -> Result<Self, CodecError>;
}

#[diagnostic::do_not_recommend]
impl<T, Enc> ResponseModel<Enc> for T
where
    T: Input,
    T::Axis: ResponseLane<T, Enc>,
{
    fn read<M: IncomingMessage>(codec: &Enc, response: &M) -> Result<Self, CodecError> {
        <T::Axis as ResponseLane<T, Enc>>::read(codec, response)
    }
}

/// An axis whose responses a codec reads. Machinery behind [`DecodedResponse`]; never named in user
/// code.
#[doc(hidden)]
pub trait ReadByCodec {}

impl<T> ReadByCodec for Solo<T> {}
impl<S> ReadByCodec for SoloSet<S> {}

/// A response a codec reads, which is what [`Request::codec`] and [`SentRequest::codec`] take one
/// for: a `serde` type or an [`InMessages`] enum.
///
/// You never implement it.
#[diagnostic::on_unimplemented(
    message = "`{Self}` reads its own bytes, so a codec named for the response would do nothing",
    note = "leave `.codec(..)` out: the response is constructed from the payload itself"
)]
pub trait DecodedResponse {}

#[diagnostic::do_not_recommend]
impl<T: Input> DecodedResponse for T where T::Axis: ReadByCodec {}

/// The error of a request, by the step that failed.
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
///         // The response is not a quote, and another request brings the same one.
///         Err(RequestError::Decode(_)) => HandlerOutcome::drop(),
///         // No response came: the next attempt may get one.
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RequestError<E> {
    /// The request was not sent: it did not encode, or the broker did not take it.
    #[error("the request was not sent: {0}")]
    NotSent(#[source] PublishError<E>),
    /// The request was sent, and no response came in time.
    #[error("no response came in time")]
    TimedOut,
    /// The request was sent, and the broker failed before a response came.
    #[error("the broker failed before a response came: {0}")]
    Failed(#[source] E),
    /// The response came, and it does not read as the response type.
    #[error("the response does not decode: {0}")]
    Decode(#[source] CodecError),
}

impl<E> From<NoResponse<E>> for RequestError<E> {
    fn from(err: NoResponse<E>) -> Self {
        match err {
            NoResponse::Failed(source) => Self::Failed(source),
            // Every other reason is the absence of a response.
            _ => Self::TimedOut,
        }
    }
}

/// What sending a request comes to, on one sink with one codec position.
pub(super) type RequestOutcome<Sink, Message, Enc> = Result<
    SentRequest<
        <Sink as RequestSink>::Pending,
        <Message as MessageResponse>::Response,
        <Sink as RequestSink>::Reader<Enc>,
    >,
    RequestError<<Sink as PublishSink>::Error>,
>;

pin_project! {
    /// A request on its way out: what [`request`](super::PublishBuilder::request) returns.
    ///
    /// Awaiting it sends the request and gives the [`SentRequest`] back.
    /// [`response`](Self::response) sends it and waits for the response. Nothing is sent
    /// before one of the two is awaited.
    ///
    /// # Examples
    ///
    /// See [`request`](super::PublishBuilder::request).
    #[must_use = "a request is sent when it is awaited, or when its response() is"]
    pub struct Request<Sending> {
        #[pin]
        sending: Sending,
    }
}

impl<Sending> Request<Sending> {
    /// The request that `sending` sends. Machinery: the generated address builders wrap theirs.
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
    /// Sends the request and waits for its response.
    ///
    /// The same as awaiting the request and then [`SentRequest::response`].
    ///
    /// # Cancel safety
    ///
    /// Dropping the future may leave the request sent; its response is then given up.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError`], which says which step failed.
    // The bounds sit on the method: on the block, a request that does not compile is reported a
    // second time as a missing method.
    pub async fn response<Pending, Response, Enc, E>(self) -> Result<Response, RequestError<E>>
    where
        Sending: Future<Output = Result<SentRequest<Pending, Response, Enc>, RequestError<E>>>,
        Pending: PendingResponse<Error = E>,
        Response: ResponseModel<Enc>,
    {
        self.sending.await?.response().await
    }

    /// Names the codec of this one response. The request keeps its own codec, and a codec named
    /// twice is the last one.
    ///
    /// The format of the responses is as a rule the mount site's to say, with
    /// [`response_codec`](crate::RouterWith::response_codec), and this wins over it. Where
    /// neither is named, the codec that encoded the request reads the response: the one of the
    /// slot, or the one [`with_codec`](super::PublishBuilder::with_codec) named. The generated
    /// document reports the codec of the mount site and not this one.
    ///
    /// A response that reads its own bytes takes no codec, so naming one does not compile.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(all(feature = "json", feature = "cbor"))]
    /// # mod demo {
    /// use ruststream::codec::CborCodec;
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
    ///     let request = QuoteRequest { id: order.id };
    ///     // The request goes out in the codec of the slot, and the response comes in CBOR.
    ///     let sending = pricing.message(&request).request().codec(CborCodec);
    ///     match sending.response().await {
    ///         Ok(quote) => {
    ///             tracing::info!(order.id, quote.price, "priced");
    ///             HandlerOutcome::ack()
    ///         }
    ///         Err(_) => HandlerOutcome::retry(),
    ///     }
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn codec<Pending, Response, Enc, E, ResponseCodec>(
        self,
        codec: ResponseCodec,
    ) -> Request<RequestWithCodec<Sending, ResponseCodec>>
    where
        Sending: Future<Output = Result<SentRequest<Pending, Response, Enc>, RequestError<E>>>,
        Response: DecodedResponse,
        ResponseCodec: Codec,
    {
        Request::new(RequestWithCodec {
            sending: self.sending,
            codec: Some(codec),
        })
    }
}

pin_project! {
    /// A request on its way out whose response has a codec of its own. Machinery behind
    /// [`Request::codec`]; never named in user code.
    // A future of its own rather than an async block, which would hold the sending twice: as it
    // was captured and as it is awaited.
    #[doc(hidden)]
    pub struct RequestWithCodec<Sending, ResponseCodec> {
        #[pin]
        sending: Sending,
        // Taken by the poll that finishes the sending.
        codec: Option<ResponseCodec>,
    }
}

impl<Sending, ResponseCodec, Pending, Response, Enc, E> Future
    for RequestWithCodec<Sending, ResponseCodec>
where
    Sending: Future<Output = Result<SentRequest<Pending, Response, Enc>, RequestError<E>>>,
{
    type Output = Result<SentRequest<Pending, Response, CallCodec<ResponseCodec>>, RequestError<E>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let sent = ready!(this.sending.poll(cx));
        let codec = this
            .codec
            .take()
            .expect("a finished request is not polled again");
        Poll::Ready(sent.map(|sent| sent.read_with(CallCodec(codec))))
    }
}

/// A request that is sent, waiting for its response.
///
/// A response that comes while the service is busy with something else waits here. Dropping the
/// value gives the response up.
///
/// # Examples
///
/// See [`request`](super::PublishBuilder::request).
#[must_use = "dropping a sent request gives its response up: await response()"]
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

    /// Replaces the codec position that reads the response.
    fn read_with<Named>(self, codec: Named) -> SentRequest<Pending, Response, Named> {
        SentRequest::new(self.pending, codec)
    }

    /// Names the codec of the response: [`Request::codec`], on the request that is sent.
    ///
    /// # Examples
    ///
    /// See [`Request::codec`].
    pub fn codec<ResponseCodec: Codec>(
        self,
        codec: ResponseCodec,
    ) -> SentRequest<Pending, Response, CallCodec<ResponseCodec>>
    where
        Response: DecodedResponse,
    {
        self.read_with(CallCodec(codec))
    }
}

impl<Pending, Response, Enc> fmt::Debug for SentRequest<Pending, Response, Enc> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SentRequest").finish_non_exhaustive()
    }
}

impl<Pending: PendingResponse, Response, Enc> SentRequest<Pending, Response, Enc> {
    /// Waits for the response and reads it.
    ///
    /// The time the request waits counts from its sending, so work done in between is part of
    /// it. The response is settled here: acknowledged when it reads, dropped when it does not.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives the response up.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::TimedOut`] when no response came in time,
    /// [`RequestError::Failed`] when the broker failed while the request waited, and
    /// [`RequestError::Decode`] when the response does not read as the response type.
    // The bound sits on the method: on the block, a response that does not read is reported as a
    // missing method, without what to do about it.
    pub async fn response(self) -> Result<Response, RequestError<Pending::Error>>
    where
        Response: ResponseModel<Enc>,
    {
        let response = self.pending.wait().await?;
        let read = Response::read(&self.codec, &response);
        settle::<Response, _>(response, read.is_ok()).await;
        read.map_err(RequestError::Decode)
    }
}

/// Settles one response. The service has it either way, so a broker that refuses the settlement is
/// a warning and not the request's error.
async fn settle<Response, M: Settle>(response: M, read: bool) {
    let settled = if read {
        response.ack().await
    } else {
        response.nack(false).await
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

/// A request sent through a slot, as its publish path hands it back.
pub(crate) struct Sent<Pending> {
    pending: Pending,
    /// The harness's count of the request.
    #[cfg(feature = "testing")]
    hold: Option<RequestHold>,
}

/// The leaf a request gives a slot's publish path: a publisher whose `send` sends a request.
///
/// A path (transforms, publish layers) ends in a publish and returns no value, so the request
/// ends in this publisher, and what waits for the response is left in `sent`.
pub(crate) struct RequestLeaf<'a, P: Requester, M> {
    publisher: &'a SlotPublisher<P, M>,
    timeout: Option<Duration>,
    sent: &'a Handover<Sent<P::Pending>>,
}

impl<'a, P: Requester, M> RequestLeaf<'a, P, M> {
    pub(crate) const fn new(
        publisher: &'a SlotPublisher<P, M>,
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

impl<P: Requester, M> Clone for RequestLeaf<'_, P, M> {
    fn clone(&self) -> Self {
        Self::new(self.publisher, self.timeout, self.sent)
    }
}

impl<P: Requester, M: OutSlot> Publisher for RequestLeaf<'_, P, M> {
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
        let hold = hold_request();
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

    fn base_headers(&self) -> Option<&HeaderSet> {
        self.publisher.base_headers()
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.publisher.carries_headers(destination)
    }
}

/// What waits for the response to a request sent through a slot: the broker's own, reporting its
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
        let response = self.sent.pending.wait().await;
        // The request counts as work in progress until its response is here.
        #[cfg(feature = "testing")]
        drop(self.sent.hold);
        response.map_err(|err| match err {
            NoResponse::Failed(source) => NoResponse::Failed((self.report)(source)),
            _ => NoResponse::TimedOut,
        })
    }

    fn time_left(&self) -> Duration {
        self.sent.pending.time_left()
    }
}

/// The error of a request a publish layer did not pass on: the layer reported success, and
/// nothing was sent.
#[derive(Debug, Clone, Copy, Error)]
#[error("a publish layer did not pass the request on to the broker")]
pub(crate) struct Withheld;
