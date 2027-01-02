//! The publish builder: one call shape for every publish, with the positions a message type
//! leaves open.
//!
//! A publish is a value (or bytes), a destination, optionally typed headers, and - for a value -
//! a codec. The builder carries one position per piece and resolves each at the most specific
//! level that names it, so the surfaces differ in what they *declare*, never in which method to
//! call. Which positions exist at a call site is decided by the message type's
//! [`OutgoingDestination`] declaration, so an under-specified publish does not compile.

#[cfg(ruststream_alloc)]
use alloc::boxed::Box;
#[cfg(ruststream_alloc)]
use alloc::string::String;
use core::error::Error as StdError;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;
use ruststream_core::MaybeSync;

use ruststream_core::{EncodeBuf, PayloadBuf};
use serde::Serialize;
use thiserror::Error;

use crate::codec::{ActiveCodec as Codec, CodecError, Encoding, overflow_error};
use crate::copied::{CopiedPayload, NameCow, copy_or_empty, empty_payload, form_of, supplied_text};
use crate::{
    CallerName, FixedName, HeaderSet, HeadersContract, MessageHeaders, NameTemplate, NoHeaders,
    OutgoingDestination, OutgoingMessage, PayloadForm, SerializeHeadersError, WithHeaders,
};
use ruststream_core::KeptPayload;
#[cfg(not(ruststream_alloc))]
use ruststream_core::codec::CodecFailure;
#[cfg(not(ruststream_alloc))]
use ruststream_core::wire::WireFailure;

use super::base::sink_base;
use super::request::{
    CarriedCodec, MessageResponse, Patience, Request, RequestError, RequestOutcome, RequestSink,
    SentRequest, WaitsForNothing, Within,
};
use super::scratch::Scratch;
use super::sink::{CallCodec, PublishCodec, PublishSink, SinkRefusal};
use crate::publish_failure::FailedMessage;
use crate::wire::Serialized;

/// A publish under construction: the entry point's payload plus the positions still open.
///
/// Built by the `message(..)` entry point of every publish surface (an
/// [`Out`](crate::Out) slot, a transaction scope, any [`Publisher`](crate::Publisher)
/// through [`PublishExt`](super::PublishExt)), and finished by
/// [`publish`](Self::publish). The type parameters are the positions:
///
/// * `Sink` - where the bytes go, a [`PublishSink`](super::sink::PublishSink).
/// * `Body` - [`MessageBody`], the value to encode. The runtime also fills this position with a
///   crate-internal byte body where it republishes a delivery it already holds as bytes.
/// * `Enc` - the codec position ([`PublishCodec`]); `()` on the byte body, which has none.
/// * `Hdrs` - [`HeadersUnset`], [`TypedHeaders`] or [`MapHeaders`].
/// * `Dest` - the destination: [`FixedName`] and [`SuppliedName`] are resolved, [`CallerName`]
///   and [`NameTemplate`] are still waiting for the call site.
///
/// Beside the positions it carries the broker's per-message settings
/// ([`PublishSink::Options`](super::sink::PublishSink::Options)), unset until a step of the broker's own extension trait fills one
/// in through [`options_mut`](Self::options_mut); what no step touches keeps what the publish
/// policy fixed.
///
/// You never name this type; the entry points return it and the compiler carries it.
#[must_use = "a publish builder does nothing until publish() is awaited"]
pub struct PublishBuilder<Sink: PublishSink, Body, Enc, Hdrs, Dest> {
    sink: Sink,
    body: Body,
    codec: Enc,
    headers: Hdrs,
    dest: Dest,
    options: Option<Sink::Options>,
}

impl<Sink: PublishSink, Body, Enc, Hdrs, Dest> fmt::Debug
    for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishBuilder").finish_non_exhaustive()
    }
}

/// The payload of a typed publish: the value to encode with the resolved codec.
///
/// `Wait` is what [`timeout`](PublishBuilder::timeout) said about the response, on a message that
/// has one.
#[derive(Debug, Clone, Copy)]
pub struct MessageBody<'a, T, Wait = ()> {
    value: &'a T,
    // How long a request waits for its response; nothing, and no bytes, on a publish.
    wait: Wait,
}

impl<'a, T, Wait> MessageBody<'a, T, Wait> {
    /// The value alone. By a call that spends the body, so a publish keeps nothing of `Wait` in its
    /// future, where a type that may need a drop would hold the whole body across the send.
    fn into_value(self) -> &'a T {
        self.value
    }
}

/// The payload of a byte publish: the bytes to send as they are.
#[derive(Debug, Clone, Copy)]
pub struct RawBody<'a>(&'a [u8]);

/// The headers position before anything fills it: the message travels with no headers of its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct HeadersUnset;

/// The headers position filled with a typed contract value, serialized into the header map one
/// entry per field when the publish runs.
#[derive(Debug, Clone, Copy)]
pub struct TypedHeaders<'a, H: ?Sized>(&'a H);

/// The headers position filled with an already-built [`Headers`](ruststream_core::Headers), sent
/// as it is.
#[derive(Debug, Clone, Default)]
pub struct MapHeaders(HeaderSet);

/// A destination named at the call site, the resolved form of [`CallerName`].
#[derive(Debug, Clone)]
pub struct SuppliedName<'a>(NameCow<'a>);

/// A destination that the publish can be sent to: fixed by the declaration, or named at the call.
///
/// This is what separates a publish that is ready to run from one whose call site has not said
/// where the message goes. [`CallerName`] and [`NameTemplate`] deliberately do not implement it.
#[diagnostic::on_unimplemented(
    message = "this publish has no destination yet",
    note = "a message type declaring no name takes one at the call: `.to(\"orders.archived\")`; \
            one declaring a name template opens its placeholder setters with `.to()`, and the \
            publish appears once every placeholder is bound"
)]
pub trait ResolvedName {
    /// The destination this publish goes to, given the type's declared name (used by the
    /// fixed form, ignored by the supplied one).
    fn resolve<'n>(&'n self, declared: &'n str) -> &'n str;
}

impl ResolvedName for FixedName {
    fn resolve<'n>(&'n self, declared: &'n str) -> &'n str {
        declared
    }
}

impl ResolvedName for SuppliedName<'_> {
    fn resolve<'n>(&'n self, _declared: &'n str) -> &'n str {
        supplied_text(&self.0)
    }
}

/// What a headers position contributes to the outgoing message.
///
/// Implemented by the three header states; the publish calls it once, just before the message
/// leaves, against the map the sink's base
/// ([`base_headers`](crate::Publisher::base_headers)) already filled - empty when there is no
/// base. A position writes over that map key by key, which is what gives the call site the last
/// word over the handle it published through.
pub trait PublishHeaders {
    /// Writes this position's headers over the outgoing message's map, one key at a time.
    ///
    /// # Errors
    ///
    /// Returns [`SerializeHeadersError`] when a typed contract value is not a flat struct or
    /// string-keyed map.
    fn write(self, headers: &mut HeaderSet) -> Result<(), SerializeHeadersError>;
}

impl PublishHeaders for HeadersUnset {
    fn write(self, _headers: &mut HeaderSet) -> Result<(), SerializeHeadersError> {
        Ok(())
    }
}

impl<H: Serialize + ?Sized> PublishHeaders for TypedHeaders<'_, H> {
    fn write(self, headers: &mut HeaderSet) -> Result<(), SerializeHeadersError> {
        headers.insert_typed(self.0)
    }
}

impl PublishHeaders for MapHeaders {
    fn write(self, headers: &mut HeaderSet) -> Result<(), SerializeHeadersError> {
        #[cfg(ruststream_alloc)]
        headers.overwrite_with(self.0);
        // A fixed map can run out of room; the call fails the way a full typed header does.
        #[cfg(not(ruststream_alloc))]
        headers
            .overwrite_with(&self.0)
            .map_err(|_| SerializeHeadersError::Full)?;
        Ok(())
    }
}

/// A headers position that satisfies a message's declared header contract.
///
/// The contract comes from the message type ([`MessageHeaders`]): a type declaring
/// `#[outgoing(headers = Meta)]` publishes only with `with_headers(&meta)`, and a type declaring
/// none publishes without typed headers. The byte entry point has no contract, so every position
/// is admissible there.
#[diagnostic::on_unimplemented(
    message = "the headers of this publish do not match the message's `{C}` contract",
    note = "a message declaring `#[outgoing(headers = Meta)]` is published as \
            `.message(&value).with_headers(&meta)`; one declaring no contract takes no contract \
            value (an arbitrary map still travels through `.with_headers(headers)`)"
)]
pub trait SatisfiesContract<C: HeadersContract> {}

impl SatisfiesContract<NoHeaders> for HeadersUnset {}

// A contract-less message may still carry arbitrary transport headers; that map says nothing
// about the message's declared shape, so it does not stand in for a contract.
impl SatisfiesContract<NoHeaders> for MapHeaders {}

impl<H> SatisfiesContract<WithHeaders<H>> for TypedHeaders<'_, H> {}
/// The failure a value reports when its own encoder rejects it, erased so that one error type
/// serves every wire format.
///
/// Without `alloc` it holds the error's text, cut to a fixed room of 96 bytes.
///
/// It is what `#[derive(Serialized)]` names as [`Serialized::Error`] for a type that serializes
/// itself through `#[wire(encode = ..)]`. A hand-written impl names its own error instead -
/// [`Infallible`](core::convert::Infallible) where the bytes are already there.
#[cfg(ruststream_alloc)]
#[derive(Debug, Error)]
#[error(transparent)]
pub struct SerializePayloadError(Box<dyn StdError + Send + Sync>);

#[cfg(ruststream_alloc)]
impl SerializePayloadError {
    /// Erases one wire format's encode failure.
    #[must_use]
    pub fn new(source: impl StdError + Send + Sync + 'static) -> Self {
        Self(Box::new(source))
    }
}

/// See the `alloc` form.
#[cfg(not(ruststream_alloc))]
#[derive(Debug)]
pub struct SerializePayloadError(heapless::String<96>);

#[cfg(not(ruststream_alloc))]
impl SerializePayloadError {
    /// Keeps the text of one wire format's encode failure.
    #[must_use]
    pub fn new(source: impl fmt::Display) -> Self {
        use fmt::Write;
        let mut text = heapless::String::new();
        // A text past the room is cut: `write!` into a full string fails, and the head is kept.
        let _ = write!(text, "{source}");
        Self(text)
    }
}

#[cfg(not(ruststream_alloc))]
impl fmt::Display for SerializePayloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(not(ruststream_alloc))]
impl StdError for SerializePayloadError {}

/// What a `#[wire(encode = ..)]` function may return: nothing, or a result. Machinery behind the
/// derive, so that a format whose writer cannot fail is not made to pretend it can.
///
/// There is no counterpart for `decode`: `Result<Self, E>` and a bare `Self` overlap as soon as
/// the decoded type is itself a `Result`, so the decode half names a fallible function and says
/// so - which every self-describing format's reader is anyway.
#[doc(hidden)]
pub trait EncodeOutcome {
    /// Normalizes the outcome into the trait's error.
    ///
    /// # Errors
    ///
    /// Returns [`SerializePayloadError`] carrying the format's own error, when there was one.
    fn finish(self) -> Result<(), SerializePayloadError>;
}

impl EncodeOutcome for () {
    fn finish(self) -> Result<(), SerializePayloadError> {
        Ok(())
    }
}

#[cfg(ruststream_alloc)]
impl<E: StdError + Send + Sync + 'static> EncodeOutcome for Result<(), E> {
    fn finish(self) -> Result<(), SerializePayloadError> {
        self.map_err(SerializePayloadError::new)
    }
}

#[cfg(not(ruststream_alloc))]
impl<E: fmt::Display> EncodeOutcome for Result<(), E> {
    fn finish(self) -> Result<(), SerializePayloadError> {
        self.map_err(SerializePayloadError::new)
    }
}

/// The encoded wire of a typed publish: the resolved codec serializes the value.
#[derive(Debug, Clone, Copy)]
pub struct EncodedWire;

/// The serialized wire of a typed publish: the value already carries its bytes
/// ([`Serialized`]), and they leave as they are, with no codec.
#[derive(Debug, Clone, Copy)]
pub struct SerializedWire;

/// The wire of a typed publish value: whether the resolved codec serializes it.
///
/// Implemented for every `serde::Serialize` value (the [`EncodedWire`]: the resolved codec
/// encodes it), and per-type for [`Serialized`] values (the [`SerializedWire`]: the bytes leave
/// as they are) - `#[derive(Serialized)]` writes that impl, or see [`Serialized`] for the
/// hand-written form. The projection is what lets one `message(&value)` entry serve both wires:
/// the value's type picks the lane, and the call site does not change.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not pick a publish wire",
    note = "a typed publish takes a `serde::Serialize` value (the resolved codec encodes it) or \
            a `#[derive(Serialized)]` type (its bytes leave as they are)"
)]
pub trait MessageWire {
    /// The value's wire: [`EncodedWire`] or [`SerializedWire`].
    type Wire;
}

// Without the opt-out, a type on neither lane is reported only through this impl's nested
// `Serialize` obligation - serde's missing-derive guidance, one lane. With it the failure names
// `MessageWire` (and, where rustc consults the trait directly, its both-lanes note); the
// method-call path still leads with serde's note, which stays the right fix for the common case.
#[diagnostic::do_not_recommend]
impl<T: Serialize> MessageWire for T {
    type Wire = EncodedWire;
}

/// What can go wrong producing a publish payload: the resolved codec rejected the value, or the
/// value's own encoder did. Machinery behind [`WirePayload`]; never named in user code.
#[doc(hidden)]
#[derive(Debug, Error)]
pub enum PayloadError {
    /// The encoded wire's codec failed.
    #[error(transparent)]
    Codec(#[from] CodecError),
    /// The serialized wire's own encoder failed.
    #[cfg(ruststream_alloc)]
    #[error(transparent)]
    Serialize(Box<dyn StdError + Send + Sync>),
}

/// How one wire produces the outgoing payload for a value. Machinery behind the publish
/// terminals, keyed by the value's [`MessageWire`] projection; never named in user code.
///
/// This is the point at which an encoded publish demands a codec: the encoded wire's impl needs
/// `Enc: PublishCodec`, the serialized wire's needs nothing of `Enc` at all.
#[diagnostic::on_unimplemented(
    message = "no codec is available to encode `{T}` for this publish",
    label = "this publish has no codec to encode with",
    note = "enable a codec feature on `ruststream` (`json`, `cbor` or `msgpack`), name one for \
            this publish with `.with_codec(JsonCodec)`, or give `{T}` its own bytes with \
            `#[derive(Serialized)]` so no codec is needed"
)]
#[doc(hidden)]
pub trait WirePayload<T, Enc> {
    /// Produces the bytes that leave, in the form the sink's publisher declared: the encoded
    /// wire runs the resolved codec, the serialized wire asks the value and never touches the
    /// codec. `buf` is the publish path's scratch, which a lending publisher's payload is
    /// written into and lent from.
    ///
    /// # Errors
    ///
    /// Returns [`PayloadError`] when the encoded wire's codec rejects the value, or the
    /// serialized wire's own encoder does.
    fn payload<'v, Form: PayloadForm>(
        value: &'v T,
        codec: &Enc,
        buf: &'v mut EncodeBuf,
    ) -> Result<Form::Form<'v>, PayloadError>;
}

impl<T: Serialize, Enc: PublishCodec> WirePayload<T, Enc> for EncodedWire {
    fn payload<'v, Form: PayloadForm>(
        value: &'v T,
        codec: &Enc,
        buf: &'v mut EncodeBuf,
    ) -> Result<Form::Form<'v>, PayloadError> {
        Ok(Form::encoded(
            &Encoding::new(codec.codec(), value),
            Form::encode_slot(buf),
        )?)
    }
}

impl<T: Serialized, Enc> WirePayload<T, Enc> for SerializedWire {
    fn payload<'v, Form: PayloadForm>(
        value: &'v T,
        _codec: &Enc,
        buf: &'v mut EncodeBuf,
    ) -> Result<Form::Form<'v>, PayloadError> {
        #[cfg(ruststream_alloc)]
        return Form::serialized(value, Form::encode_slot(buf))
            .map_err(|err| PayloadError::Serialize(Box::new(err)));
        // The value's own error cannot be carried without a heap; the cause is its kind.
        #[cfg(not(ruststream_alloc))]
        Form::serialized(value, Form::encode_slot(buf)).map_err(|err| {
            PayloadError::Codec(CodecError::Encode(match err {
                WireFailure::Full(_) => CodecFailure::BufferFull,
                WireFailure::Value(_) => CodecFailure::Type,
            }))
        })
    }
}

/// The error of the publish builder: encoding the payload, serializing the typed headers, or the
/// sink itself.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PublishError<E> {
    /// The codec failed to encode the message payload.
    #[error("encoding the message failed: {0}")]
    Encode(#[source] CodecError),
    /// The value's own encoder failed to produce its bytes.
    #[cfg(ruststream_alloc)]
    #[error("serializing the message's own bytes failed: {0}")]
    Serialize(#[source] Box<dyn StdError + Send + Sync>),
    /// The typed headers did not serialize into a header map.
    #[error("serializing the typed headers failed: {0}")]
    Headers(#[source] SerializeHeadersError),
    /// The sink (the broker publisher, or the transaction) rejected the message.
    #[error("publishing the message failed: {source}")]
    Publish {
        /// The sink's own error.
        #[source]
        source: E,
        /// The message the sink did not send, when its client gave it back and, in a build
        /// without `alloc`, a place held it. It is a [`Serialized`] value, so another `Out`
        /// publishes it unchanged.
        message: Option<FailedMessage>,
    },
}

impl<E> PublishError<E> {
    /// The message the sink did not send, when its client gave it back and, in a build without
    /// `alloc`, a place held it.
    #[must_use]
    pub const fn unsent(&self) -> Option<&FailedMessage> {
        match self {
            Self::Publish { message, .. } => message.as_ref(),
            _ => None,
        }
    }
}

impl<E> From<PayloadError> for PublishError<E> {
    fn from(err: PayloadError) -> Self {
        match err {
            PayloadError::Codec(err) => Self::Encode(err),
            #[cfg(ruststream_alloc)]
            PayloadError::Serialize(err) => Self::Serialize(err),
        }
    }
}

impl<Sink: PublishSink, Body, Enc, Hdrs, Dest> PublishBuilder<Sink, Body, Enc, Hdrs, Dest> {
    /// The whole-tuple constructor the entry points and the position transitions share.
    pub(crate) const fn new(
        sink: Sink,
        body: Body,
        codec: Enc,
        headers: Hdrs,
        dest: Dest,
        options: Option<Sink::Options>,
    ) -> Self {
        Self {
            sink,
            body,
            codec,
            headers,
            dest,
            options,
        }
    }

    /// The broker's per-message settings for this publish, still unset (`None`) until something
    /// fills them in.
    ///
    /// The one seam a broker extends the builder through. A broker ships an extension trait
    /// bounded on its own options type, so its steps appear on a builder over its own publisher
    /// and nowhere else; each step reaches in here, sets one field, and returns the builder. What
    /// no step touches stays unset, and the publish policy's own settings apply to it.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::runtime::{PublishBuilder, PublishSink};
    ///
    /// // The broker's settings: every field optional, so a call says only what it changes.
    /// #[derive(Clone, Default)]
    /// struct MqttOptions {
    ///     retain: Option<bool>,
    /// }
    ///
    /// // The broker's own step, in its prelude. The bound is what keeps it off every other
    /// // broker's builder.
    /// trait MqttSteps {
    ///     #[must_use]
    ///     fn retain(self, retain: bool) -> Self;
    /// }
    ///
    /// impl<Sink, Body, Enc, Hdrs, Dest> MqttSteps for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
    /// where
    ///     Sink: PublishSink<Options = MqttOptions>,
    /// {
    ///     fn retain(mut self, retain: bool) -> Self {
    ///         self.options_mut().get_or_insert_with(MqttOptions::default).retain = Some(retain);
    ///         self
    ///     }
    /// }
    /// ```
    pub const fn options_mut(&mut self) -> &mut Option<Sink::Options> {
        &mut self.options
    }
}

/// Starts a typed publish: `value` is encoded with `codec`, and the destination position is the
/// one the type declares.
#[doc(hidden)]
pub fn message_of<Sink, T, Enc>(
    sink: Sink,
    value: &T,
    codec: Enc,
) -> PublishBuilder<Sink, MessageBody<'_, T>, Enc, HeadersUnset, T::Form>
where
    Sink: PublishSink,
    T: OutgoingDestination,
{
    PublishBuilder::new(
        sink,
        MessageBody { value, wait: () },
        codec,
        HeadersUnset,
        <T::Form as Default>::default(),
        None,
    )
}

/// Starts a byte publish: the payload travels as it is, and the destination is named at the call.
///
/// Every runtime path carries a typed value or its own erased publisher, so this entry exists for
/// the suite that drives the builder's own steps over bytes.
#[cfg(test)]
#[cfg(ruststream_alloc)]
pub(crate) fn raw_of<Sink, B>(
    sink: Sink,
    payload: &B,
) -> PublishBuilder<Sink, RawBody<'_>, (), HeadersUnset, CallerName>
where
    Sink: PublishSink,
    B: AsRef<[u8]> + ?Sized,
{
    PublishBuilder::new(
        sink,
        RawBody(payload.as_ref()),
        (),
        HeadersUnset,
        CallerName,
        None,
    )
}

impl<'a, Sink: PublishSink, T, Wait, Enc, Hdrs, Dest>
    PublishBuilder<Sink, MessageBody<'a, T, Wait>, Enc, Hdrs, Dest>
{
    /// Names the codec for this publish, the most specific level of the codec ladder: it wins
    /// over the surface's codec, which in turn won over the application's and the crate default.
    ///
    /// Only the encoded wire has this position: bytes are sent as they are, and a
    /// [`Serialized`] value's bytes leave as they are too - a codec named for one would be
    /// silently ignored, so naming it does not compile.
    // The wire bound rejects the misuse where it is written instead of letting the named codec
    // become a no-op on the serialized wire.
    pub fn with_codec<C: Codec>(
        self,
        codec: C,
    ) -> PublishBuilder<Sink, MessageBody<'a, T, Wait>, CallCodec<C>, Hdrs, Dest>
    where
        T: MessageWire<Wire = EncodedWire>,
    {
        PublishBuilder::new(
            self.sink,
            self.body,
            CallCodec(codec),
            self.headers,
            self.dest,
            self.options,
        )
    }
}

/// What may fill the headers position of a publish: a borrowed contract value, or an
/// already-built [`Headers`](ruststream_core::Headers).
///
/// The two differ in what they say about the message, not in how they are written: a borrowed
/// value is the message's declared contract, serialized one entry per field, while a map is the
/// transport level and stands for no contract at all (a message type declaring one still demands
/// its value). Which of the two a call site passed rides in the type, so
/// [`with_headers`](PublishBuilder::with_headers) is one method and the contract check stays a compile
/// error either way.
///
/// You never implement it: [`Headers`](ruststream_core::Headers) and `&H` of every serializable
/// `H` already do.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot fill the headers of a publish",
    note = "pass the message's declared contract by reference (`.with_headers(&meta)`), or an \
            already-built header map by value (`.with_headers(headers)`)"
)]
pub trait HeaderSource {
    /// The headers position this source resolves to: [`TypedHeaders`] or [`MapHeaders`].
    type Position;

    /// Moves the source into its position.
    fn into_position(self) -> Self::Position;
}

// A borrowed value is the contract form: it is serialized into the map when the publish runs, so
// the `Serialize` bound stays on `PublishHeaders` - an unserializable value must fail at the
// publish, with serde's own guidance, not at "no such method".
impl<'a, H: ?Sized> HeaderSource for &'a H {
    type Position = TypedHeaders<'a, H>;

    fn into_position(self) -> Self::Position {
        TypedHeaders(self)
    }
}

impl HeaderSource for HeaderSet {
    type Position = MapHeaders;

    fn into_position(self) -> Self::Position {
        MapHeaders(self)
    }
}

impl<Sink: PublishSink, Body, Enc, Dest> PublishBuilder<Sink, Body, Enc, HeadersUnset, Dest> {
    /// Supplies the headers of this publish: the message's declared contract by reference, or an
    /// already-built [`Headers`](ruststream_core::Headers) by value.
    ///
    /// A contract value is checked against the message's declaration, so a missing, extra or
    /// mismatched one is a compile error; a map carries whatever the caller put in it and stands
    /// for no contract, so a message type declaring one is not satisfied by a map. On the byte
    /// entry point either form is accepted: bytes declare no contract.
    ///
    /// The position is filled once. A borrow is cheap - nothing is serialized until the publish
    /// runs.
    ///
    /// # Examples
    ///
    /// A type that declares a header contract publishes only with it:
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Serialize, Deserialize)]
    /// struct ChunkMeta {
    ///     task_id: u64,
    ///     chunk_no: u32,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "chunks.done", headers = ChunkMeta)]
    /// struct ChunkDone {
    ///     output_key: String,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(ChunkDone)]
    /// struct Events;
    ///
    /// #[derive(Deserialized)]
    /// struct Chunk<'a>(&'a [u8]);
    ///
    /// #[subscriber("chunks.raw")]
    /// async fn convert(
    ///     chunk: &Chunk<'_>,
    ///     Headers(meta): Headers<ChunkMeta>,
    ///     Out(events): Out<impl Publisher, Events>,
    /// ) -> HandlerOutcome {
    ///     let done = ChunkDone {
    ///         output_key: format!("chunks/{}/{}.part", meta.task_id, meta.chunk_no),
    ///     };
    ///     if events.message(&done).with_headers(&meta).publish().await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     let _ = chunk.0.len();
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn with_headers<S: HeaderSource>(
        self,
        headers: S,
    ) -> PublishBuilder<Sink, Body, Enc, S::Position, Dest> {
        PublishBuilder::new(
            self.sink,
            self.body,
            self.codec,
            headers.into_position(),
            self.dest,
            self.options,
        )
    }
}

impl<Sink: PublishSink, Body, Enc, Hdrs> PublishBuilder<Sink, Body, Enc, Hdrs, CallerName> {
    /// Names the destination of this publish.
    ///
    /// Present when the message type declares no name of its own, and on the byte entry point.
    /// Pass a `&str` (the borrowed, no-allocation case) or a `String` (a computed one).
    pub fn to<'n>(
        self,
        name: impl Into<NameCow<'n>>,
    ) -> PublishBuilder<Sink, Body, Enc, Hdrs, SuppliedName<'n>> {
        PublishBuilder::new(
            self.sink,
            self.body,
            self.codec,
            self.headers,
            SuppliedName(name.into()),
            self.options,
        )
    }
}

impl<Sink, T, Wait, Enc, Hdrs>
    PublishBuilder<Sink, MessageBody<'_, T, Wait>, Enc, Hdrs, NameTemplate>
where
    Sink: PublishSink,
    T: TemplateAddress<Self>,
{
    /// Opens the placeholder setters of a templated destination: one per `{placeholder}` of the
    /// type's declared name, in any order, with the publish terminal appearing once the last one
    /// is bound.
    ///
    /// An unbound placeholder rides in the returned builder's type, so the compile error names
    /// the segment that is missing.
    pub fn to(self) -> T::Builder {
        T::begin(self)
    }
}

/// A destination template's binding builder: what `to()` opens for a type whose declared name
/// carries placeholders.
///
/// Implemented by `#[derive(Outgoing)]` on a type with a templated `name`; the associated
/// [`Builder`](Self::Builder) is the generated value carrying one setter per placeholder. You
/// never implement it by hand.
pub trait TemplateAddress<Cont> {
    /// The generated builder, with every placeholder still unbound.
    type Builder;

    /// Opens the builder over the publish it will finish.
    fn begin(cont: Cont) -> Self::Builder;
}

/// The unbound state of one address placeholder.
///
/// The segment marker rides in the type so the compile error of an unfinished address names the
/// placeholder that was forgotten, the way an unbound [`Out`](crate::Out) slot names
/// itself. `#[derive(Outgoing)]` generates one marker per placeholder of the declared name.
#[derive(Debug, Clone, Copy, Default)]
pub struct MissingSegment<S>(PhantomData<fn() -> S>);

impl<S> MissingSegment<S> {
    /// The unbound placeholder, as the generated builder starts it.
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

/// One address placeholder that carries a value, and so can be rendered into the destination.
///
/// The publish terminal of a generated address builder takes this witness once per placeholder,
/// so an address with a placeholder still in its [`MissingSegment`] state is rejected by a bound
/// the compiler can explain rather than by the terminal not existing. Implemented for the bound
/// representation only; you never implement it by hand.
#[diagnostic::on_unimplemented(
    message = "this address still has an unbound placeholder",
    note = "a name template opens one setter per placeholder, and the publish appears once \
            every one of them is bound"
)]
pub trait BoundSegment: fmt::Display {}

#[cfg(ruststream_alloc)]
impl BoundSegment for String {}

#[cfg(not(ruststream_alloc))]
impl<const ROOM: usize> BoundSegment for heapless::String<ROOM> {}

/// A publish whose destination is rendered by a generated address builder.
///
/// The terminal a templated `to()` chain calls once every placeholder is bound; the rendered
/// address is the only thing the generated code adds to the publish the builder already carries.
pub trait PublishAt {
    /// The sink's error, as reported through [`PublishError`].
    type Error;

    /// Runs the publish against the rendered address.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] when the payload cannot be encoded, the typed headers cannot be
    /// serialized, or the sink rejects the message.
    fn publish_at(self, name: &str) -> impl Future<Output = Result<(), PublishError<Self::Error>>>;
}

/// A request whose destination is rendered by a generated address builder: what [`PublishAt`]
/// is to a publish.
pub trait RequestAt {
    /// The sink's error, as reported through [`RequestError`].
    type Error;

    /// The request once it is sent: the [`SentRequest`] its response is read from.
    type Sent;

    /// Sends the request to the rendered address.
    ///
    /// # Errors
    ///
    /// Returns [`RequestError::NotSent`] when the request does not encode, its headers do not
    /// serialize, or the broker does not take it.
    fn request_at(
        self,
        name: &str,
    ) -> impl Future<Output = Result<Self::Sent, RequestError<Self::Error>>>;
}

/// A refused send, before the bytes it kept are taken out of the place they were lent from.
enum Refused<'p, E> {
    /// A failure that has nothing to hand back.
    Other(PublishError<E>),
    /// The sink's refusal, with a lease on the message it returned.
    Sink(SinkRefusal<'p, E>),
}

impl<E> Refused<'_, E> {
    /// The error, with the unsent message moved out of its place and made the owner of its bytes.
    /// `lent` takes the bytes a lending sink was shown, given where they were; the caller owns
    /// them and so can move them out instead of copying.
    fn into_error(self, lent: impl FnOnce(usize, usize) -> CopiedPayload) -> PublishError<E> {
        match self {
            Self::Other(err) => err,
            Self::Sink(refusal) => {
                let (source, unsent) = refusal.into_parts();
                PublishError::Publish {
                    source,
                    message: unsent.map(|(destination, payload, headers)| {
                        let payload = match payload {
                            KeptPayload::Owned(bytes) => bytes,
                            KeptPayload::Lent { addr, len } => lent(addr, len),
                        };
                        FailedMessage::new(&destination, Some(payload), headers)
                    }),
                }
            }
        }
    }
}

/// Sends one message, applying the headers position, the broker's settings and the sink. A
/// refused message moves into the places the sink brings, or into `own`.
async fn deliver<'v, 'p, Sink: PublishSink, Hdrs: PublishHeaders>(
    sink: &'p mut Sink,
    own: &'p Sink::OwnPlaces,
    name: &'v str,
    payload: <Sink::Payload as PayloadForm>::Form<'v>,
    headers: Hdrs,
    options: Option<&Sink::Options>,
) -> Result<(), Refused<'p, Sink::Error>> {
    // The one place the outgoing map is built: the sink's base first, where the destination keeps
    // headers, the publish's own headers over it. A sink without a base yields the empty map this
    // always started from, so nothing is cloned and nothing is allocated on the path every
    // publisher takes today.
    let (base, _) = sink_base(&*sink, name);
    let mut map = base.cloned().unwrap_or_default();
    headers
        .write(&mut map)
        .map_err(|err| Refused::Other(PublishError::Headers(err)))?;
    #[cfg(ruststream_alloc)]
    let msg = OutgoingMessage::assembled(name, payload, map);
    // The map stays where it was written, in this publish's state, and the message borrows it:
    // the layers below move a pointer, never the fixed room.
    #[cfg(not(ruststream_alloc))]
    let msg = OutgoingMessage::assembled(
        name,
        <Sink::Payload as PayloadForm>::shortened(payload),
        &map,
    );
    Sink::send(sink, msg, options, own)
        .await
        .map_err(Refused::Sink)
}

/// Produces the value's wire payload and sends it, shared by the resolved and the rendered
/// terminals. The wire is the value's own ([`MessageWire`]): a `Serialize` value encodes with
/// the resolved codec, a [`Serialized`] one leaves byte-for-byte and the codec is never called.
async fn wire_and_send<Sink, T, Enc, Hdrs>(
    mut sink: Sink,
    codec: Enc,
    value: &T,
    headers: Hdrs,
    name: &str,
    options: Option<&Sink::Options>,
) -> Result<(), PublishError<Sink::Error>>
where
    Sink: PublishSink,
    T: MessageWire + MaybeSync,
    T::Wire: WirePayload<T, Enc>,
    Hdrs: PublishHeaders,
{
    // The buffer a publish to a lending transport writes into, and the one a serialized value
    // writes into whichever form it leaves in. A handle used outside a dispatch loop has no
    // loop buffer to reuse, so it takes the thread's; a taking transport is handed the codec's
    // own buffer and never touches the slot.
    let mut buf = Scratch::of::<Sink::Payload>();
    let payload =
        <T::Wire as WirePayload<T, Enc>>::payload::<Sink::Payload>(value, &codec, &mut buf)?;
    // The place a refused message moves into where the sink brings none of its own.
    let own = Sink::OwnPlaces::default();
    let refused = match deliver(&mut sink, &own, name, payload, headers, options).await {
        Ok(()) => return Ok(()),
        Err(refused) => refused,
    };
    // A refusal is the cold path. The bytes a lending sink was shown are the scratch's own where
    // the codec wrote them, and the scratch is moved out whole; otherwise they are the value's
    // own bytes, which the value produces again.
    Err(refused.into_error(|addr, len| {
        if addr == buf.as_ptr() as usize && len == buf.len() {
            return buf.split_off_frozen();
        }
        let mut spare = PayloadBuf::new();
        <T::Wire as WirePayload<T, Enc>>::payload::<Sink::Payload>(value, &codec, &mut spare)
            .map_or_else(|_| empty_payload(), |own| copy_or_empty(own.as_ref()))
    }))
}

// No `Enc: PublishCodec` here: what a publish needs of its codec position is the wire's business,
// and the serialized wire needs nothing. The encoded wire carries the bound through
// `WirePayload`, so a value that must be encoded still demands a resolved codec - and a value
// carrying its own bytes publishes in a build with no codec at all.
impl<Sink, T, Wait, Enc, Hdrs, Dest> PublishBuilder<Sink, MessageBody<'_, T, Wait>, Enc, Hdrs, Dest>
where
    Sink: PublishSink,
    T: OutgoingDestination + MessageHeaders + MaybeSync,
    Hdrs: PublishHeaders,
{
    /// Publishes the value to the resolved destination, on the value's own wire
    /// ([`MessageWire`]): a `Serialize` value encodes with the resolved codec, a
    /// [`Serialized`] one leaves byte-for-byte.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] when the codec rejects an encoded value, the typed headers do
    /// not serialize, or the sink rejects the message.
    ///
    /// # Cancel safety
    ///
    /// As cancel-safe as the sink's own send: dropping the future mid-flight may leave the
    /// message in an indeterminate state.
    // The position bounds sit on the method, not on the impl block: on the block an
    // under-specified publish reads as "method not found" and loses the guidance the bounds
    // carry, the wire projection's both-lanes note included.
    pub async fn publish(self) -> Result<(), PublishError<Sink::Error>>
    where
        T: MessageWire,
        T::Wire: WirePayload<T, Enc>,
        Hdrs: SatisfiesContract<T::Contract>,
        Dest: ResolvedName,
        Wait: WaitsForNothing,
    {
        let Self {
            sink,
            body,
            codec,
            headers,
            dest,
            options,
        } = self;
        // The fixed form's name is borrowed straight from the declaration; the supplied form
        // ignores it and lends its own.
        let name = dest.resolve(T::DESTINATION);
        wire_and_send(
            sink,
            codec,
            body.into_value(),
            headers,
            name,
            options.as_ref(),
        )
        .await
    }

    /// Sends the value as a request, on a type that declares its response
    /// (`#[outgoing(response = Quote)]`) and through a publisher that sends requests
    /// ([`Requester`](crate::Requester)).
    ///
    /// Awaited, it sends the request and gives the [`SentRequest`] back, whose
    /// [`response`](SentRequest::response) waits for the response.
    /// [`response`](Request::response) called on the unsent request does both.
    ///
    /// The request leaves as a publish does: encoded with the resolved codec, with its headers,
    /// through the transforms and the publish layers. The response is decoded with the same codec,
    /// unless the mount site names another with
    /// [`response_codec`](crate::RouterWith::response_codec), or the call with
    /// [`codec`](Request::codec).
    /// How long to wait is a setting of the publish policy, and [`timeout`](Self::timeout)
    /// changes it for this request.
    ///
    /// # Errors
    ///
    /// The future reports [`RequestError::NotSent`] when the request does not encode or the
    /// broker does not take it.
    ///
    /// # Cancel safety
    ///
    /// As cancel-safe as the sink's own send: dropping the future mid-flight may leave the
    /// request sent, with nobody to take its response.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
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
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "orders.waiting")]
    /// struct Waiting {
    ///     id: u64,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(QuoteRequest, Waiting)]
    /// struct Pricing;
    ///
    /// #[subscriber("orders")]
    /// async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    ///     // The request is sent here.
    ///     let Ok(sent) = pricing.message(&QuoteRequest { id: order.id }).request().await else {
    ///         return HandlerOutcome::retry();
    ///     };
    ///     // The handler goes on while the response is on its way.
    ///     if pricing.message(&Waiting { id: order.id }).publish().await.is_err() {
    ///         return HandlerOutcome::retry();
    ///     }
    ///     match sent.response().await {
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
    pub fn request(self) -> Request<impl Future<Output = RequestOutcome<Sink, T, Enc>>>
    where
        T: MessageResponse + MessageWire,
        Sink: RequestSink,
        Enc: CarriedCodec,
        T::Wire: WirePayload<T, Enc>,
        Hdrs: SatisfiesContract<T::Contract>,
        Dest: ResolvedName,
        Wait: Patience,
    {
        Request::new(async move {
            let Self {
                sink,
                body,
                codec,
                headers,
                dest,
                options,
            } = self;
            let name = dest.resolve(T::DESTINATION);
            wire_and_request(sink, codec, body, headers, name, options.as_ref()).await
        })
    }
}

impl<'a, Sink: PublishSink, T, Enc, Hdrs, Dest>
    PublishBuilder<Sink, MessageBody<'a, T>, Enc, Hdrs, Dest>
{
    /// Says how long this request waits for its response, over what the publish policy says.
    ///
    /// The time counts from the sending. The step exists for a request alone: a chain that has it
    /// ends in [`request`](Self::request), and one that ends in `publish` does not compile.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use std::time::Duration;
    ///
    /// use ruststream::memory::prelude::*;
    /// use serde::{Deserialize, Serialize};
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
    /// /// The price, unless it takes longer than the page that shows it can wait.
    /// async fn quick_price<P: Requester>(pricing: &P, id: u64) -> Option<u64> {
    ///     let quote = pricing
    ///         .message(&QuoteRequest { id })
    ///         .timeout(Duration::from_millis(200))
    ///         .request()
    ///         .response()
    ///         .await;
    ///     quote.ok().map(|quote| quote.price)
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn timeout(
        self,
        timeout: Duration,
    ) -> PublishBuilder<Sink, MessageBody<'a, T, Within>, Enc, Hdrs, Dest>
    where
        T: MessageResponse,
    {
        PublishBuilder::new(
            self.sink,
            MessageBody {
                value: self.body.value,
                wait: Within(timeout),
            },
            self.codec,
            self.headers,
            self.dest,
            self.options,
        )
    }
}

/// Produces the request's wire payload and sends it: what [`wire_and_send`] is to a publish, shared
/// by the resolved and the rendered terminals. The codec position goes on with the sent request,
/// to read the response with.
async fn wire_and_request<Sink, T, Wait, Enc, Hdrs>(
    sink: Sink,
    codec: Enc,
    body: MessageBody<'_, T, Wait>,
    headers: Hdrs,
    name: &str,
    options: Option<&Sink::Options>,
) -> RequestOutcome<Sink, T, Enc>
where
    Sink: RequestSink,
    T: MessageWire + MessageResponse + MaybeSync,
    T::Wire: WirePayload<T, Enc>,
    Enc: CarriedCodec,
    Hdrs: PublishHeaders,
    Wait: Patience,
{
    let mut buf = Scratch::of::<Sink::Payload>();
    let payload =
        <T::Wire as WirePayload<T, Enc>>::payload::<Sink::Payload>(body.value, &codec, &mut buf)
            .map_err(|err| RequestError::NotSent(err.into()))?;
    let (base, _) = sink_base(&sink, name);
    let mut map = base.cloned().unwrap_or_default();
    headers
        .write(&mut map)
        .map_err(|err| RequestError::NotSent(PublishError::Headers(err)))?;
    #[cfg(ruststream_alloc)]
    let msg = OutgoingMessage::assembled(name, payload, map);
    #[cfg(not(ruststream_alloc))]
    let msg = OutgoingMessage::assembled(
        name,
        <Sink::Payload as PayloadForm>::shortened(payload),
        &map,
    );
    let sent = sink.send_request(msg, options, body.wait.timeout()).await;
    let pending = sent.map_err(|source| {
        RequestError::NotSent(PublishError::Publish {
            source,
            message: None,
        })
    })?;
    Ok(SentRequest::new(pending, sink.reader(codec)))
}

// The future is `Send` exactly where the sink, the codec and the headers are: the
// multi-thread runner checks that at the mount of the body that calls it.
#[allow(clippy::future_not_send)]
impl<Sink, T, Wait, Enc, Hdrs> PublishAt
    for PublishBuilder<Sink, MessageBody<'_, T, Wait>, Enc, Hdrs, NameTemplate>
where
    Sink: PublishSink,
    T: OutgoingDestination + MessageHeaders + MessageWire + MaybeSync,
    T::Wire: WirePayload<T, Enc>,
    Hdrs: PublishHeaders + SatisfiesContract<T::Contract>,
    Wait: WaitsForNothing,
{
    type Error = Sink::Error;

    async fn publish_at(self, name: &str) -> Result<(), PublishError<Sink::Error>> {
        let Self {
            sink,
            body,
            codec,
            headers,
            options,
            ..
        } = self;
        wire_and_send(
            sink,
            codec,
            body.into_value(),
            headers,
            name,
            options.as_ref(),
        )
        .await
    }
}

// As above: `Send` exactly where its parts are.
#[allow(clippy::future_not_send)]
impl<Sink, T, Wait, Enc, Hdrs> RequestAt
    for PublishBuilder<Sink, MessageBody<'_, T, Wait>, Enc, Hdrs, NameTemplate>
where
    Sink: RequestSink,
    T: OutgoingDestination + MessageHeaders + MessageResponse + MessageWire + MaybeSync,
    Enc: CarriedCodec,
    T::Wire: WirePayload<T, Enc>,
    Hdrs: PublishHeaders + SatisfiesContract<T::Contract>,
    Wait: Patience,
{
    type Error = Sink::Error;
    type Sent = SentRequest<Sink::Pending, T::Response, Sink::Reader<Enc>>;

    async fn request_at(self, name: &str) -> Result<Self::Sent, RequestError<Sink::Error>> {
        let Self {
            sink,
            body,
            codec,
            headers,
            options,
            ..
        } = self;
        wire_and_request(sink, codec, body, headers, name, options.as_ref()).await
    }
}

impl<Sink, Hdrs, Dest> PublishBuilder<Sink, RawBody<'_>, (), Hdrs, Dest>
where
    Sink: PublishSink,
    Hdrs: PublishHeaders,
{
    /// Publishes the bytes as they are, to the destination named at the call site.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] when the typed headers do not serialize, or the sink rejects the
    /// message.
    ///
    /// # Cancel safety
    ///
    /// As cancel-safe as the sink's own send: dropping the future mid-flight may leave the
    /// message in an indeterminate state.
    // On the method for the same reason as on the typed terminal: a bytes publish that never
    // named its destination has to read as the missing `to(..)`, not as a missing method.
    pub async fn publish(self) -> Result<(), PublishError<Sink::Error>>
    where
        Dest: ResolvedName,
    {
        let Self {
            sink,
            body,
            headers,
            dest,
            options,
            ..
        } = self;
        // Bytes declare no name of their own, so the destination is always the supplied one.
        let name = dest.resolve("");
        // The caller owns these bytes and keeps them for the length of the call: a transport
        // that reads them is lent them, and only one that keeps them is handed a buffer.
        let bytes = body.0;
        // A transport that keeps the bytes is handed a copy; past the fixed room there is none.
        let Some(payload) = form_of::<Sink::Payload>(bytes) else {
            return Err(PublishError::Encode(overflow_error()));
        };
        let mut sink = sink;
        let own = Sink::OwnPlaces::default();
        deliver(&mut sink, &own, name, payload, headers, options.as_ref())
            .await
            .map_err(|refused| refused.into_error(|_, _| copy_or_empty(bytes)))
    }
}
