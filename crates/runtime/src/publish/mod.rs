//! Outgoing message and the publish middleware pipeline.
//!
//! What a handler publishes - the reply of a `#[subscriber(.., reply(..))]` form, and every
//! message that leaves through an injected [`Out`](super::Out) slot - flows through the chain of
//! [`PublishLayer`] added to its app or router before reaching the broker publisher. The
//! publishes of a transaction the handler opens go to the broker as they are.
//!
//! Middleware transform the payload (for example, wrap it in a Confluent / Avro envelope) and
//! enrich the headers (content-type, schema id), or observe it (publish metrics). The chain is
//! symmetric to the consume-side static [`Stack`](super::Stack).

#[cfg(ruststream_alloc)]
use alloc::boxed::Box;
#[cfg(ruststream_alloc)]
use core::pin::Pin;

#[cfg(ruststream_alloc)]
use crate::lifecycle::BoxError;
pub use crate::outgoing::{Outgoing, OutgoingName};
pub use crate::wire::{Serialized, WireBytes};
#[cfg(ruststream_alloc)]
use ruststream_core::IfSend;

// The boxed future of the DYNAMIC middleware path only (PublishDynLayer / PublishDynNext).
// The static pipeline returns unboxed RPITIT futures; only the opt-in runtime-composed list
// pays this allocation, and it exists only where there is a heap to box on.
#[cfg(ruststream_alloc)]
pub(super) type PublishFut<'a> = IfSend<
    Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send + 'a>>,
    Pin<Box<dyn Future<Output = Result<(), BoxError>> + 'a>>,
>;

mod sealed {
    /// Seals [`ReplyPublisher`](super::ReplyPublisher): the reply-publishing strategies are the
    /// two live sinks above, not an extension point.
    pub trait Sealed {}

    impl<P, C, PL, BL> Sealed for super::TypedPublisher<P, C, PL, BL> {}
    impl<P, C, PL, BL> Sealed for super::Transactional<P, C, PL, BL> {}
}

mod bare;
mod builder;
#[cfg(ruststream_alloc)]
mod dynamic;
mod ext;
mod out;
mod pipeline;
mod placed;
mod publisher;
mod reply;
mod request;
mod response_codec;
mod scratch;
mod sink;
mod to_requester;
mod transaction;
mod transform;
mod wiring;

#[cfg(ruststream_alloc)]
pub(crate) use bare::LayerNeedsHeadersError;
pub(crate) use bare::keeps_headers;
pub use bare::{BareOutgoing, BarePublishLayer, BarePublishNext};
#[doc(hidden)]
pub use bare::{
    HeadersOptional, QueueOf, ReplyLeaf, ReplyOf, RetryCopiesAndDeadLettersOf, ServesBare, SlotOf,
};
pub(crate) use bare::{Publishes, refused, warn_left_out};
pub use builder::message_of;
#[cfg(test)]
#[cfg(ruststream_alloc)]
pub(crate) use builder::raw_of;
pub use builder::{
    BoundSegment, EncodedWire, HeaderSource, HeadersUnset, MapHeaders, MessageBody, MessageWire,
    MissingSegment, PayloadError, PublishAt, PublishBuilder, PublishError, PublishHeaders,
    RequestAt, ResolvedName, SatisfiesContract, SerializedWire, SuppliedName, TemplateAddress,
    TypedHeaders, WirePayload,
};
pub use builder::{EncodeOutcome, SerializePayloadError};
#[cfg(ruststream_alloc)]
pub use dynamic::{PublishDynLayer, PublishDynNext, PublishDynStack};
pub use ext::PublishExt;
pub use out::{
    LowerOutTransforms, NamedDestinationSend, NarrowToUse, OutPipeline, PipelinePublishError,
    SendOnlyPolicy, SlotStackUse, SlotTransforms,
};
pub(crate) use pipeline::SendThrough;
pub use pipeline::{
    OverPipeline, PublishIdentity, PublishLayer, PublishNext, PublishPipeline, PublishStack,
};
pub use placed::{SharedPlaces, WithPlaces};
pub use publisher::{Transactional, TypedPublisher};
pub use reply::{BatchRefusal, ReplyPublisher};
pub use request::{
    CarriedCodec, DecodedResponse, MessageResponse, Patience, ReadsResponses, Request,
    RequestError, RequestSink, RequestWithCodec, ResponseLane, ResponseModel, SentRequest,
    SlotPending, WaitsForNothing, Within,
};
pub(crate) use request::{RequestLeaf, Withheld};
pub use response_codec::{MountResponseCodec, ResponsesReadBy, SlotResponseCodec};
pub use sink::{
    CallCodec, KeepsPlaces, KeptPlaces, PublishCodec, PublishSink, SinkOutcome, SinkRefusal,
    UnnamedCodec,
};
pub use to_requester::ToRequester;
pub use transaction::{
    Admits, AnyDeclared, TransactionPublishError, TransactionScope, TypedTransaction,
};
pub use transform::{
    BatchPublishTransform, BatchPublishTransformStack, BatchTransformIdentity, ContextKind,
    DestinationSettled, DestinationUse, Either, FitsOffer, FitsTaken, ForBatch, ForReply, ForSlot,
    Names, NamesDestination, NamingOffered, NamingUntaken, PublishContext, PublishTransform,
    PublishTransformIdentity, PublishTransformStack, Reads, SlotContext, for_batch,
};
pub use wiring::{
    AddBatchReplyTransform, AddReplyTransform, CodecSlotOpen, Direct, InTransaction,
    MapReplyPolicy, NameReplyCodec, PublishingDirectly, RawReplyWiring, ReplyWiring,
    TransactionalReply,
};

#[cfg(test)]
#[cfg(ruststream_alloc)]
mod tests;
