//! A declared set of message models one subscription receives: the receiving counterpart of
//! [`OutMessages`](crate::OutMessages).
//!
//! `#[derive(InMessages)]` on an enum whose variants each wrap one model makes the enum a
//! handler input. Each variant decodes through its model's own path (the codec of the mount for
//! a `serde` model, [`Deserialized`] for one that reads its own bytes), the set picks the variant
//! by its rule, and the generated document lists one message per variant.

#[cfg(ruststream_alloc)]
use alloc::boxed::Box;
#[cfg(ruststream_alloc)]
use alloc::format;
#[cfg(ruststream_alloc)]
use alloc::string::String;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
#[cfg(ruststream_alloc)]
use core::any::type_name;
use core::fmt;
use core::hash::Hash;
use ruststream_core::MaybeSendSync;

#[cfg(ruststream_alloc)]
use serde::Serialize;
use serde::de::DeserializeOwned;
#[cfg(ruststream_alloc)]
use thiserror::Error;

#[cfg(ruststream_alloc)]
use crate::BytesMut;
use crate::codec::{ActiveCodec as Codec, CodecError, FrameNames, decode_error};
use crate::handle::{Deserialized, Input, Solo, SoloDeserialized};
#[cfg(ruststream_alloc)]
use crate::metadata::IncomingMessageMetadata;
use crate::{IncomingMessage, MessageInfo};
#[cfg(not(ruststream_alloc))]
use ruststream_core::codec::CodecFailure;

/// A declared set of message models a handler receives on one subscription, as
/// `#[derive(InMessages)]` implements it on an enum whose variants each wrap one model.
///
/// The enum is the handler's input: the set decodes one delivery into the variant it picks, and
/// the generated document lists every variant's model as a message of the subscription, with
/// that model's own name, description, headers and content type. The variant is picked left to
/// right by default, by the function `#[in_messages(discriminate = path)]` names, by the frame
/// the decode codec reads with `#[in_messages(by_codec)]`, or by the header
/// `#[in_messages(header = "..")]` names with one `#[in_messages(value = "..")]` per variant.
///
/// The trait takes the decode codec as a parameter. A set whose rule does not read the codec
/// implements it for every codec; a `by_codec` set implements it for the codecs that implement
/// [`FrameNames`](crate::codec::FrameNames) for each of its models, so mounting it under any
/// other codec is a compile error at the mount site. A bound on a set names the codec:
/// `Set: InMessages<DecodeCodec>`.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::Deserialize;
///
/// /// An order was placed.
/// #[derive(Deserialize, MessageInfo)]
/// struct OrderCreated {
///     id: u64,
/// }
///
/// /// An order was cancelled, sent as Protobuf by another service.
/// #[derive(Clone, PartialEq, prost::Message, Deserialized, MessageInfo)]
/// #[wire(prost)]
/// struct OrderCancelled {
///     #[prost(uint64, tag = "1")]
///     id: u64,
/// }
///
/// #[derive(InMessages)]
/// #[in_messages(header = "event")]
/// enum OrderEvent {
///     #[in_messages(value = "created")]
///     Created(OrderCreated),
///     #[in_messages(value = "cancelled")]
///     Cancelled(OrderCancelled),
/// }
///
/// #[subscriber("orders")]
/// async fn on_event(event: &OrderEvent) -> HandlerOutcome {
///     match event {
///         OrderEvent::Created(created) => tracing::info!(created.id, "created"),
///         OrderEvent::Cancelled(cancelled) => tracing::info!(cancelled.id, "cancelled"),
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(on_event)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
///
/// A set decodes by its own rule, so it is never a `serde` type as well:
///
/// ```compile_fail
/// use ruststream::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize, MessageInfo)]
/// struct OrderCreated {
///     id: u64,
/// }
///
/// #[derive(Deserialize, InMessages)]
/// enum OrderEvent {
///     Created(OrderCreated),
/// }
/// ```
///
/// # Implementing by hand
///
/// Without the derive a set is two impls: this trait, with the rule written out and one
/// [`IncomingMessageMetadata`] per model, and the [`Input`] spelling that puts the enum on the
/// set lane. Each model decodes through [`InVariant::decode_variant`] and describes itself
/// through [`InVariant::describe`], named as the variant of this set: `<Model as
/// InVariant<Set>>`.
///
/// ```
/// use ruststream::codec::{Codec, CodecError};
/// use ruststream::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct OrderCreated {
///     id: u64,
/// }
///
/// impl MessageInfo for OrderCreated {
///     const NAME: &'static str = "OrderCreated";
///     const DESCRIPTION: Option<&'static str> = Some("An order was placed.");
/// }
///
/// #[derive(Deserialize)]
/// struct OrderCancelled {
///     id: u64,
/// }
///
/// impl MessageInfo for OrderCancelled {
///     const NAME: &'static str = "OrderCancelled";
///     const DESCRIPTION: Option<&'static str> = Some("An order was cancelled.");
/// }
///
/// enum OrderEvent {
///     Created(OrderCreated),
///     Cancelled(OrderCancelled),
/// }
///
/// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// enum OrderEventKind {
///     Created,
///     Cancelled,
/// }
///
/// /// The `event` header names the variant; the rule is the one `#[in_messages(header =
/// /// "event")]` writes.
/// impl<DecodeCodec: Codec> InMessages<DecodeCodec> for OrderEvent {
///     type Kind = OrderEventKind;
///
///     fn decode<M: IncomingMessage>(codec: &DecodeCodec, msg: &M) -> Result<Self, CodecError> {
///         let kind = match msg.headers().get("event") {
///             Some(b"created") => OrderEventKind::Created,
///             Some(b"cancelled") => OrderEventKind::Cancelled,
///             Some(other) => {
///                 return Err(CodecError::Decode(
///                     format!("no variant for event `{}`", String::from_utf8_lossy(other)).into(),
///                 ));
///             }
///             None => return Err(CodecError::Decode("no `event` header".into())),
///         };
///         let payload = msg.payload();
///         match kind {
///             OrderEventKind::Created => {
///                 <OrderCreated as InVariant<Self>>::decode_variant(codec, payload)
///                     .map(OrderEvent::Created)
///             }
///             OrderEventKind::Cancelled => {
///                 <OrderCancelled as InVariant<Self>>::decode_variant(codec, payload)
///                     .map(OrderEvent::Cancelled)
///             }
///         }
///     }
///
///     fn incoming() -> Vec<IncomingMessageMetadata> {
///         vec![
///             <OrderCreated as InVariant<Self>>::describe()
///                 .with_discriminator(HeaderDiscriminator::new("event", "created")),
///             <OrderCancelled as InVariant<Self>>::describe()
///                 .with_discriminator(HeaderDiscriminator::new("event", "cancelled")),
///         ]
///     }
/// }
///
/// impl Input for OrderEvent {
///     type Axis = SoloSet<OrderEvent>;
/// }
/// ```
pub trait InMessages<DecodeCodec: Codec>: Sized + MaybeSendSync + 'static {
    /// The kinds of the set: one unit variant per model, what a discriminator names.
    type Kind: Copy + Eq + Hash + fmt::Debug + MaybeSendSync + 'static;

    /// Decodes one delivery into the variant the set's rule picks.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when no variant decodes the delivery, when the rule picks none, or
    /// when the variant it picks does not decode. The subscriber's decode failure policy settles
    /// the delivery.
    fn decode<M: IncomingMessage>(codec: &DecodeCodec, msg: &M) -> Result<Self, CodecError>;

    /// The models of the set, in the order of the variants, as the generated document lists
    /// them.
    #[cfg(ruststream_alloc)]
    fn incoming() -> Vec<IncomingMessageMetadata>;
}

/// The codec of a `by_codec` set names one of its models: the bound `#[derive(InMessages)]`
/// writes once per model.
///
/// It holds for a set under every codec that implements [`FrameNames`] for the model. The set is
/// the `Self` of the bound so that the error names it and the model beside the codec. Machinery
/// behind the derive; never named in user code.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "the message set `{Self}` does not decode with the codec `{DecodeCodec}`: its frame \
               does not name `{Model}`",
    label = "mounted under `{DecodeCodec}` here",
    note = "a set declared with `#[in_messages(by_codec)]` decodes only under a codec that \
            implements `FrameNames` for each of its models: mount it in a scope or router whose \
            codec does"
)]
pub trait NamedByFrame<DecodeCodec: Codec, Model> {
    /// Whether the frame the codec read names `Model`.
    fn named(frame: &DecodeCodec::Frame<'_>) -> bool;
}

// The bound on the codec is what the user reads; the trait behind it is the machinery of the
// check, so its own message stays out of the error.
#[diagnostic::do_not_recommend]
impl<Set, DecodeCodec, Model> NamedByFrame<DecodeCodec, Model> for Set
where
    DecodeCodec: FrameNames<Model>,
{
    #[inline]
    fn named(frame: &DecodeCodec::Frame<'_>) -> bool {
        <DecodeCodec as FrameNames<Model>>::names(frame)
    }
}

/// A codec that only stands in the codec position of a set, so the document can list the models of
/// a set where no mount named a codec: the response to a request, on the request's own type. It
/// encodes and decodes nothing. Machinery; never named in user code.
#[cfg(ruststream_alloc)]
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default)]
pub struct ListingCodec;

#[cfg(ruststream_alloc)]
impl Codec for ListingCodec {
    type Frame<'a> = ();

    fn encode<T: Serialize>(&self, _value: &T) -> Result<BytesMut, CodecError> {
        Err(CodecError::Encode(Box::new(ListsOnly)))
    }

    fn decode<T: DeserializeOwned>(&self, _bytes: &[u8]) -> Result<T, CodecError> {
        Err(CodecError::Decode(Box::new(ListsOnly)))
    }

    fn frame<'a>(&'a self, _payload: &'a [u8]) -> Result<Self::Frame<'a>, CodecError> {
        Err(CodecError::Decode(Box::new(ListsOnly)))
    }
}

// A `by_codec` set lists its models under any codec that names them.
#[cfg(ruststream_alloc)]
impl<Model> FrameNames<Model> for ListingCodec {
    fn names(_frame: &Self::Frame<'_>) -> bool {
        false
    }
}

#[cfg(ruststream_alloc)]
#[derive(Debug, Error)]
#[error("this codec lists the models of a set and carries no message")]
struct ListsOnly;

/// One model of an [`InMessages`] set: what every variant's type must be.
///
/// A model derives [`MessageInfo`] (the document needs its name) and decodes through its own
/// path: the codec of the mount for a `serde::Deserialize` type, [`Deserialized`] for a type that
/// constructs itself from the payload and owns what it constructs (a `prost` message). The
/// bound is checked where the set is declared, so a variant that fits neither path is an error
/// on that variant.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be a variant of the message set `{Set}`",
    note = "a variant wraps one message model: a type deriving `MessageInfo` that decodes through \
            the codec of the mount (`serde::Deserialize`) or constructs itself from the payload \
            bytes (`Deserialized`, owning what it constructs)"
)]
pub trait InVariant<Set>: Sized + MaybeSendSync + 'static {
    /// True when the model reads its own bytes ([`Deserialized`]): no codec decodes it, so its
    /// message in the document carries no media type and no schema by design.
    const DESERIALIZED: bool;

    /// Decodes one payload through the model's own path.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when the payload does not decode as this model.
    fn decode_variant<DecodeCodec: Codec>(
        codec: &DecodeCodec,
        payload: &[u8],
    ) -> Result<Self, CodecError>;

    /// What the document lists for this model: its [`MessageInfo`] name and description, and
    /// its lane. The set adds the model's schemas and, under the header rule, the value that
    /// names it.
    #[must_use]
    #[cfg(ruststream_alloc)]
    fn describe() -> IncomingMessageMetadata;
}

// The lane the model's own `Input` impl put it on is the machinery of the check, not the
// mistake: the trait's own message names the model and the set, so the impl stays out of the
// error.
#[diagnostic::do_not_recommend]
impl<Set, Model> InVariant<Set> for Model
where
    Model: MessageInfo + Input + Sized + MaybeSendSync + 'static,
    Model::Axis: VariantLane<Model>,
{
    const DESERIALIZED: bool = <Model::Axis as VariantLane<Model>>::DESERIALIZED;

    fn decode_variant<DecodeCodec: Codec>(
        codec: &DecodeCodec,
        payload: &[u8],
    ) -> Result<Self, CodecError> {
        <Model::Axis as VariantLane<Model>>::decode(codec, payload)
    }

    #[cfg(ruststream_alloc)]
    fn describe() -> IncomingMessageMetadata {
        IncomingMessageMetadata::new(type_name::<Model>())
            .with_message_name(Some(Model::NAME))
            .with_message_description(Model::DESCRIPTION)
            .with_deserialized(<Model::Axis as VariantLane<Model>>::DESERIALIZED)
    }
}

/// The decode of one lane into an owned model, for the variants of a set. Machinery behind
/// [`InVariant`]; never named in user code.
#[doc(hidden)]
pub trait VariantLane<Model> {
    /// See [`InVariant::DESERIALIZED`].
    const DESERIALIZED: bool;

    /// Decodes one payload into the model.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError`] when the payload does not decode.
    fn decode<DecodeCodec: Codec>(codec: &DecodeCodec, payload: &[u8])
    -> Result<Model, CodecError>;
}

impl<T: DeserializeOwned> VariantLane<T> for Solo<T> {
    const DESERIALIZED: bool = false;

    fn decode<DecodeCodec: Codec>(codec: &DecodeCodec, payload: &[u8]) -> Result<T, CodecError> {
        codec.decode(payload)
    }
}

// Only an owning construction fits a variant: the enum holds the model past the delivery.
impl<F> VariantLane<F> for SoloDeserialized<F>
where
    F: for<'p> Deserialized<Output<'p> = F>,
{
    const DESERIALIZED: bool = true;

    fn decode<DecodeCodec: Codec>(_codec: &DecodeCodec, payload: &[u8]) -> Result<F, CodecError> {
        F::from_payload(payload).map_err(decode_error)
    }
}

/// The membership `#[derive(InMessages)]` writes for every variant's model:
/// `impl VariantOf<Set> for Model {}`.
///
/// A model named by two variants, through an alias or not, is two impls of this trait for one
/// type, which the compiler rejects as the conflict it is. The derive's own check on the spelling
/// of the type reports the plain case with a message of its own.
pub trait VariantOf<Set> {}

/// What a typed input declares to the generated document: one message ([`MessageInfo`]) or a
/// set of them ([`InMessages`]).
///
/// A type is one or the other. `#[derive(InMessages)]` implements this for the set, and every
/// `MessageInfo` type has it already, so deriving both on one enum is rejected as two impls of
/// this trait for the same type.
pub trait MessageDeclaration {}

impl<T: MessageInfo> MessageDeclaration for T {}

/// The failure of a set whose every variant failed to decode: each variant's own error, in the
/// order they were tried.
#[cfg(ruststream_alloc)]
#[derive(Debug, Error)]
#[error(
    "no variant of the message set `{set}` decodes the delivery: {}",
    list(failures)
)]
struct EveryVariantFailed {
    set: &'static str,
    failures: Vec<(&'static str, CodecError)>,
}

#[cfg(ruststream_alloc)]
fn list(failures: &[(&'static str, CodecError)]) -> String {
    failures
        .iter()
        .map(|(variant, err)| format!("`{variant}`: {err}"))
        .collect::<Vec<_>>()
        .join("; ")
}

/// Why a discriminated set did not decode: the rule picked no variant, or a header it reads is
/// missing or names no variant.
#[cfg(ruststream_alloc)]
#[derive(Debug, Error)]
enum NoVariant {
    #[error("the discriminator of the message set `{set}` chose no variant for the delivery")]
    Chosen { set: &'static str },
    #[error("the codec frame names no variant of the message set `{set}`")]
    FrameNamesNone { set: &'static str },
    #[error(
        "the message set `{set}` reads its variant from the `{header}` header, and the delivery \
         carries no `{header}` header"
    )]
    HeaderMissing {
        set: &'static str,
        header: &'static str,
    },
    #[error(
        "the `{header}` header is `{seen}`, which names no variant of the message set `{set}` \
         (the values are {})",
        known.iter().map(|value| format!("`{value}`")).collect::<Vec<_>>().join(", ")
    )]
    HeaderUnknown {
        set: &'static str,
        header: &'static str,
        seen: String,
        known: &'static [&'static str],
    },
}

/// The decode error of a left-to-right set whose every variant failed. Machinery behind the
/// derive.
#[cfg(ruststream_alloc)]
#[doc(hidden)]
#[must_use]
pub fn every_variant_failed(
    set: &'static str,
    failures: impl IntoIterator<Item = (&'static str, CodecError)>,
) -> CodecError {
    CodecError::Decode(Box::new(EveryVariantFailed {
        set,
        failures: failures.into_iter().collect(),
    }))
}
#[cfg(not(ruststream_alloc))]
#[doc(hidden)]
#[must_use]
pub fn every_variant_failed(
    set: &'static str,
    failures: impl IntoIterator<Item = (&'static str, CodecError)>,
) -> CodecError {
    let _ = (set, failures);
    CodecError::Decode(CodecFailure::Type)
}

/// The decode error of a discriminated set whose function chose no variant. Machinery behind
/// the derive.
#[cfg(ruststream_alloc)]
#[doc(hidden)]
#[must_use]
pub fn no_variant_chosen(set: &'static str) -> CodecError {
    CodecError::Decode(Box::new(NoVariant::Chosen { set }))
}
#[cfg(not(ruststream_alloc))]
#[doc(hidden)]
#[must_use]
pub fn no_variant_chosen(set: &'static str) -> CodecError {
    let _ = set;
    CodecError::Decode(CodecFailure::Type)
}

/// The decode error of a `by_codec` set whose codec frame names none of its models. Machinery
/// behind the derive.
#[cfg(ruststream_alloc)]
#[doc(hidden)]
#[must_use]
pub fn frame_names_no_variant(set: &'static str) -> CodecError {
    CodecError::Decode(Box::new(NoVariant::FrameNamesNone { set }))
}
#[cfg(not(ruststream_alloc))]
#[doc(hidden)]
#[must_use]
pub fn frame_names_no_variant(set: &'static str) -> CodecError {
    let _ = set;
    CodecError::Decode(CodecFailure::Type)
}

/// The decode error of a header-discriminated set whose header the delivery lacks. Machinery
/// behind the derive.
#[cfg(ruststream_alloc)]
#[doc(hidden)]
#[must_use]
pub fn header_missing(set: &'static str, header: &'static str) -> CodecError {
    CodecError::Decode(Box::new(NoVariant::HeaderMissing { set, header }))
}
#[cfg(not(ruststream_alloc))]
#[doc(hidden)]
#[must_use]
pub fn header_missing(set: &'static str, header: &'static str) -> CodecError {
    let _ = (set, header);
    CodecError::Decode(CodecFailure::Type)
}

/// The decode error of a header-discriminated set whose header carries a value no variant
/// declares. Machinery behind the derive.
#[cfg(ruststream_alloc)]
#[doc(hidden)]
#[must_use]
pub fn header_unknown(
    set: &'static str,
    header: &'static str,
    seen: &[u8],
    known: &'static [&'static str],
) -> CodecError {
    CodecError::Decode(Box::new(NoVariant::HeaderUnknown {
        set,
        header,
        seen: String::from_utf8_lossy(seen).into_owned(),
        known,
    }))
}
#[cfg(not(ruststream_alloc))]
#[doc(hidden)]
#[must_use]
pub fn header_unknown(
    set: &'static str,
    header: &'static str,
    seen: &[u8],
    known: &'static [&'static str],
) -> CodecError {
    let _ = (set, header, seen, known);
    CodecError::Decode(CodecFailure::Type)
}

#[cfg(test)]
#[cfg(ruststream_alloc)]
mod tests {
    use super::{
        every_variant_failed, frame_names_no_variant, header_missing, header_unknown,
        no_variant_chosen,
    };
    use crate::codec::CodecError;
    use alloc::borrow::ToOwned;
    use alloc::string::ToString;

    fn decode_error(reason: &str) -> CodecError {
        CodecError::Decode(reason.to_owned().into())
    }

    #[test]
    fn every_variant_failed_lists_each_variant_in_order() {
        let err = every_variant_failed(
            "OrderEvent",
            [
                ("Created", decode_error("missing field `id`")),
                ("Cancelled", decode_error("invalid wire type")),
            ],
        );
        assert_eq!(
            err.to_string(),
            "decode failed: no variant of the message set `OrderEvent` decodes the delivery: \
             `Created`: decode failed: missing field `id`; `Cancelled`: decode failed: invalid \
             wire type"
        );
    }

    #[test]
    fn a_discriminator_that_chose_nothing_names_the_set() {
        assert_eq!(
            no_variant_chosen("OrderEvent").to_string(),
            "decode failed: the discriminator of the message set `OrderEvent` chose no variant \
             for the delivery"
        );
    }

    #[test]
    fn a_frame_that_names_nothing_names_the_set() {
        assert_eq!(
            frame_names_no_variant("OrderEvent").to_string(),
            "decode failed: the codec frame names no variant of the message set `OrderEvent`"
        );
    }

    #[test]
    fn a_missing_header_names_the_header_and_the_set() {
        assert_eq!(
            header_missing("OrderEvent", "event").to_string(),
            "decode failed: the message set `OrderEvent` reads its variant from the `event` \
             header, and the delivery carries no `event` header"
        );
    }

    #[test]
    fn an_unknown_value_names_the_value_seen_and_the_known_ones() {
        let err = header_unknown(
            "OrderEvent",
            "event",
            b"returned",
            &["created", "cancelled"],
        );
        assert_eq!(
            err.to_string(),
            "decode failed: the `event` header is `returned`, which names no variant of the \
             message set `OrderEvent` (the values are `created`, `cancelled`)"
        );
    }

    #[test]
    fn a_value_that_is_not_text_is_rendered_lossily() {
        let err = header_unknown("OrderEvent", "event", &[0xff, b'a'], &["created"]);
        assert!(err.to_string().contains("is `\u{fffd}a`"), "{err}");
    }
}

#[cfg(test)]
#[cfg(not(ruststream_alloc))]
mod bare_tests {
    use ruststream_core::codec::CodecFailure;

    use super::{
        every_variant_failed, frame_names_no_variant, header_missing, header_unknown,
        no_variant_chosen,
    };
    use crate::codec::CodecError;

    #[test]
    fn a_set_that_decodes_nothing_reports_a_type_mismatch() {
        let errors = [
            every_variant_failed("OrderEvent", []),
            no_variant_chosen("OrderEvent"),
            frame_names_no_variant("OrderEvent"),
            header_missing("OrderEvent", "event"),
            header_unknown("OrderEvent", "event", b"x", &["created"]),
        ];
        for err in errors {
            assert!(matches!(err, CodecError::Decode(CodecFailure::Type)));
        }
    }
}
