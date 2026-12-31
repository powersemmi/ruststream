//! Publish layers that write no header.

use core::fmt;
use core::marker::PhantomData;

#[cfg(not(ruststream_alloc))]
use ruststream_core::BufferFull;
use ruststream_core::diag::warn;
use ruststream_core::{
    EnvelopeKind, FitsLayers, MaybeSend, MaybeSendSync, PayloadForm, PayloadQueue, Publisher,
};
use thiserror::Error;

use super::pipeline::{PublishLayer, PublishNext, PublishPipeline, PublishStack};
use super::{Outgoing, OutgoingName, Transactional, TypedPublisher};
use crate::PayloadBuf;
use crate::copied::{CopiedName, diagnostic_name};
use crate::lifecycle::BoxError;

/// A message on its way out, for a layer that writes no header: its destination and payload, with
/// no way to a header.
///
/// Handed to [`BarePublishLayer::on_publish`] by value, and passed on to
/// [`BarePublishNext::run`].
pub struct BareOutgoing<'a, 'body>(pub(super) &'a mut Outgoing<'body>);

impl<'body> BareOutgoing<'_, 'body> {
    /// The destination.
    #[must_use]
    pub fn name(&self) -> &str {
        self.0.name()
    }

    /// Replaces the destination.
    pub fn set_name(&mut self, name: impl Into<OutgoingName<'body>>) {
        self.0.set_name(name);
    }

    /// The payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.0.payload()
    }

    /// Mutable access to the payload buffer, copying lent bytes into it first.
    #[cfg(ruststream_alloc)]
    pub fn payload_mut(&mut self) -> &mut PayloadBuf {
        self.0.payload_mut()
    }

    /// Mutable access to the payload buffer, copying lent bytes into it first.
    ///
    /// # Errors
    ///
    /// [`BufferFull`] when lent bytes do not fit the fixed buffer of a build without `alloc`.
    #[cfg(not(ruststream_alloc))]
    pub fn payload_mut(&mut self) -> Result<&mut PayloadBuf, BufferFull> {
        self.0.payload_mut()
    }

    /// Replaces the payload.
    pub fn set_payload(&mut self, payload: impl Into<PayloadBuf>) {
        self.0.set_payload(payload);
    }
}

impl fmt::Debug for BareOutgoing<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BareOutgoing")
            .field("name", &self.name())
            .field("payload", &self.payload())
            .finish()
    }
}

/// The rest of the publish pipeline, as a [`BarePublishLayer`] continues it.
pub struct BarePublishNext<'a, N, P: Publisher>(pub(super) PublishNext<'a, N, P>);

impl<'a, N: PublishPipeline, P: Publisher> BarePublishNext<'a, N, P> {
    /// Runs the rest of the pipeline (the remaining middleware, then the send).
    pub fn run(
        self,
        out: BareOutgoing<'a, '_>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a {
        let BareOutgoing(out) = out;
        self.0.run(out)
    }
}

impl<N, P: Publisher> fmt::Debug for BarePublishNext<'_, N, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BarePublishNext").finish_non_exhaustive()
    }
}

/// Publish middleware that writes no header, so it serves queues with headers and without.
///
/// Every `BarePublishLayer` is a [`PublishLayer`], added with the same `publish_layer(..)` call
/// on the app or on a router, and stacked with layers that write headers.
///
/// Retry copies and dead letters pass the layers with the payload of the delivery, so a layer that
/// rewrites every payload rewrites theirs too: that is right only where the delivery itself undoes
/// it, before the handler and its codec.
///
/// # Examples
///
/// ```
/// use std::error::Error;
/// use std::sync::Arc;
/// use std::sync::atomic::{AtomicU64, Ordering};
///
/// use ruststream::memory::prelude::*;
/// use ruststream::runtime::{BareOutgoing, BarePublishLayer, BarePublishNext, PublishPipeline};
/// use serde::{Deserialize, Serialize};
///
/// /// Adds up the payload bytes of the publishes that succeeded.
/// #[derive(Clone, Default)]
/// struct SentBytes {
///     total: Arc<AtomicU64>,
/// }
///
/// impl SentBytes {
///     fn total(&self) -> u64 {
///         self.total.load(Ordering::Relaxed)
///     }
/// }
///
/// impl BarePublishLayer for SentBytes {
///     async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
///         &'a self,
///         out: BareOutgoing<'a, '_>,
///         next: BarePublishNext<'a, N, P>,
///     ) -> Result<(), Box<dyn Error + Send + Sync>> {
///         let bytes = out.payload().len() as u64;
///         next.run(out).await?;
///         self.total.fetch_add(bytes, Ordering::Relaxed);
///         Ok(())
///     }
/// }
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Receipt {
///     id: u64,
/// }
///
/// #[subscriber("orders", reply("receipts"))]
/// async fn confirm(order: &Order) -> Receipt {
///     Receipt { id: order.id }
/// }
///
/// fn app(sent: SentBytes) -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .publish_layer(sent)
///         .with_broker(MemoryBroker::new(), |b| b.include(confirm))
/// }
/// # fn main() {}
/// ```
pub trait BarePublishLayer: MaybeSendSync {
    /// Reads or rewrites `out`, then continues with [`BarePublishNext::run`]. An error returned
    /// without the call refuses the publish.
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a;
}

#[diagnostic::do_not_recommend]
impl<Layer: BarePublishLayer> PublishLayer for Layer {
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a {
        BarePublishLayer::on_publish(self, BareOutgoing(out), BarePublishNext(next))
    }

    const COUNTS_ON_HEADERS: bool = false;
}

/// The queue `P` publishes to from `Position`. Machinery.
#[doc(hidden)]
pub type QueueOf<P, Position> =
    <<<P as Publisher>::Payload as PayloadForm>::Envelope as EnvelopeKind>::Queue<P, Position>;

/// The position of a reply, as an error names it. Machinery.
#[doc(hidden)]
#[derive(Debug)]
pub struct ReplyOf<Reply>(PhantomData<fn() -> Reply>);

/// The position of an `Out` slot, as an error names it. Machinery.
#[doc(hidden)]
#[derive(Debug)]
pub struct SlotOf<Marker>(PhantomData<fn() -> Marker>);

/// The position of retry copies and dead letters, as an error names it. Machinery.
#[doc(hidden)]
#[derive(Debug)]
pub struct RetryCopiesAndDeadLettersOf<Source>(PhantomData<fn() -> Source>);

/// The publisher under a reply wiring. Machinery.
#[doc(hidden)]
pub trait ReplyLeaf {
    /// The publisher the replies leave through.
    type Leaf: Publisher;

    /// That publisher.
    fn leaf(&self) -> &Self::Leaf;
}

impl<P: Publisher, C, PL, BL> ReplyLeaf for TypedPublisher<P, C, PL, BL> {
    type Leaf = P;

    fn leaf(&self) -> &P {
        &self.publisher
    }
}

impl<P: Publisher, C, PL, BL> ReplyLeaf for Transactional<P, C, PL, BL> {
    type Leaf = P;

    fn leaf(&self) -> &P {
        &self.inner.publisher
    }
}

/// Whether what `publisher` sends to `destination` keeps headers: the answer of its payload form
/// where no name is known before the publish.
pub(crate) fn keeps_headers<P: Publisher>(publisher: &P, destination: Option<&str>) -> bool {
    destination.map_or(
        <<P::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS,
        |destination| publisher.carries_headers(destination),
    )
}

/// What a subscription publishes to the destination a refusal names.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Publishes {
    Replies,
    RetryCopies,
    DeadLetters,
    #[cfg(ruststream_alloc)]
    Slot(&'static str),
}

impl fmt::Display for Publishes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Replies => f.write_str("its replies"),
            Self::RetryCopies => f.write_str("its retry copies"),
            Self::DeadLetters => f.write_str("its dead letters"),
            #[cfg(ruststream_alloc)]
            Self::Slot(slot) => write!(f, "its slot `{slot}`"),
        }
    }
}

impl Publishes {
    /// The mount step that names the publisher.
    const fn step(self) -> &'static str {
        match self {
            Self::Replies => ".out_reply(..)",
            Self::RetryCopies | Self::DeadLetters => ".out_retry(..)",
            #[cfg(ruststream_alloc)]
            Self::Slot(_) => ".out(..)",
        }
    }

    /// What the error adds for a publisher the service may not know it has.
    const fn aside(self) -> &'static str {
        match self {
            Self::Replies => "",
            #[cfg(ruststream_alloc)]
            Self::Slot(_) => "",
            Self::RetryCopies | Self::DeadLetters => {
                ". A subscription has a publisher for its retry copies and dead letters even \
                 where its handler never retries: the one `.out_retry(..)` names, or the \
                 broker's default"
            }
        }
    }
}

/// Where the refused publish goes, as the refusal can tell it.
#[derive(Debug)]
pub(crate) enum Destination {
    /// A name startup knows.
    Known(CopiedName),
    /// A publish transform names a reply or a copy per delivery.
    Chosen,
    /// A slot with no name startup knows: the sentence stops before the destination.
    #[cfg(ruststream_alloc)]
    Unstated,
}

impl Destination {
    /// The word of the advice that points back at the destination the sentence named.
    const fn there(&self) -> &'static str {
        match self {
            Self::Known(_) | Self::Chosen => " there",
            #[cfg(ruststream_alloc)]
            Self::Unstated => "",
        }
    }
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Known(name) => write!(f, " to `{name}`"),
            Self::Chosen => f.write_str(" to the name its publish transform chooses"),
            #[cfg(ruststream_alloc)]
            Self::Unstated => Ok(()),
        }
    }
}

/// A layer that needs headers runs over a destination whose envelope has none, which the
/// types could not show. Raised at startup, before a delivery is handled.
#[derive(Debug, Error)]
#[error(
    "subscription `{subscription}`: publish layer `{layer}` needs headers, and the publisher of \
     {publishes} writes no headers{destination}. Name a publisher that writes headers{there} \
     with `{step}`, or remove the `.publish_layer(..)`. Or move the layer to a router whose \
     publishers all write headers: `Router::publish_layer`, mounted with `include_router`. A \
     layer that writes no header needs none: implement `BarePublishLayer` for it instead of \
     `PublishLayer`, and it runs over both{aside}",
    there = .destination.there(),
    step = .publishes.step(),
    aside = .publishes.aside()
)]
pub(crate) struct LayerNeedsHeadersError {
    layer: &'static str,
    subscription: CopiedName,
    destination: Destination,
    publishes: Publishes,
}

/// The layer's own name, without its path and parameters.
fn short_name(full: &'static str) -> &'static str {
    let path = full.split_once('<').map_or(full, |(path, _)| path);
    path.rsplit_once("::").map_or(path, |(_, name)| name)
}

/// Refuses what `layers` (the layer of a pipeline that needs headers) cannot run over:
/// `keeps_headers` is asked only where such a layer is there.
///
/// # Errors
///
/// [`LayerNeedsHeadersError`] when the destination keeps no headers.
pub(crate) fn refused(
    layers: Option<&'static str>,
    keeps_headers: impl FnOnce() -> bool,
    subscription: &str,
    destination: Option<&str>,
    publishes: Publishes,
) -> Result<(), LayerNeedsHeadersError> {
    match layers {
        Some(layer) if !keeps_headers() => Err(LayerNeedsHeadersError {
            layer: short_name(layer),
            subscription: diagnostic_name(subscription),
            destination: match (destination, &publishes) {
                (Some(name), _) => Destination::Known(diagnostic_name(name)),
                #[cfg(ruststream_alloc)]
                (None, Publishes::Slot(_)) => Destination::Unstated,
                (None, _) => Destination::Chosen,
            },
            publishes,
        }),
        _ => Ok(()),
    }
}

/// Warns at startup that the replies with ready bytes leave without `layers` (the layer of a
/// pipeline that needs headers), where `destination` keeps none: `keeps_headers` is asked only
/// where such a layer is there. The app starts, as such a reply reached the destination before
/// the layers ran over it.
pub(crate) fn warn_left_out(
    layers: Option<&'static str>,
    keeps_headers: impl FnOnce() -> bool,
    subscription: &str,
    reply_type: &str,
    destination: &str,
) {
    if let Some(layer) = layers
        && !keeps_headers()
    {
        warn!(
            target: "ruststream::lifecycle",
            subscription = %subscription,
            reply_type,
            destination = %destination,
            layer = short_name(layer),
            "the publish layer needs headers and this destination keeps none: the ready-bytes \
             replies leave without the layer, so without the headers it writes",
        );
    }
}

/// A publish layer that runs over `Publisher`, which writes no headers, at `Position`. Machinery.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "publish layer `{Self}` needs headers, and publisher `{Publisher}` writes none: \
               `{Position}`",
    label = "this publish layer runs over a publisher without headers",
    note = "name a publisher that writes headers at this position (`.out_reply(..)`, `.out(..)` \
            or `.out_retry(..)`), or remove the `.publish_layer(..)`",
    note = "or move the layer to a router whose publishers all write headers: \
            `Router::publish_layer`, mounted with `include_router`",
    note = "a layer that writes no header needs none: implement `BarePublishLayer` for it instead \
            of `PublishLayer`, and it runs over both",
    note = "a subscription has a publisher for its retry copies and dead letters even where its \
            handler never retries: the one `.out_retry(..)` names, or the broker's default"
)]
pub trait ServesBare<Publisher, Position> {}

/// A publish layer that runs over a publisher without headers, whichever that is. Machinery.
// Every such layer passes through it, so `ServesBare` has one blanket impl and its error reads the
// same whichever features are on.
///
/// A hand-written body bounds its `Out` slot alone, so its pairing is judged by a build-time
/// assert. Over a queue without headers it builds with no header layer:
///
/// ```
/// # use std::io;
/// #
/// # use ruststream::memory::ConnectedMemoryBroker;
/// # use ruststream::memory::prelude::*;
/// # use ruststream::{Bare, BytesMut, FromFramework, OutgoingMessage, PairError, PublishOutcome, Take};
/// # use serde::{Deserialize, Serialize};
/// #
/// # #[derive(Serialize, Deserialize, Outgoing, schemars::JsonSchema)]
/// # #[outgoing(name = "audit")]
/// # struct Order;
/// # #[derive(OutSlot)]
/// # #[publishes(Order)]
/// # struct Audit;
/// #
/// # #[derive(Clone)]
/// # struct FrameQueue;
/// # impl Publisher for FrameQueue {
/// #     type Payload = Bare<Take>;
/// #     type Error = io::Error;
/// #     type Options = ();
/// #     async fn send<'msg>(
/// #         &self,
/// #         _: OutgoingMessage<'msg, BytesMut>,
/// #         _: Option<&()>,
/// #         _: FromFramework,
/// #     ) -> PublishOutcome<'msg, io::Error, Bare<Take>> {
/// #         Ok(())
/// #     }
/// # }
/// # #[derive(Clone, Copy)]
/// # struct FramePublish;
/// # impl PublishPolicy<ConnectedMemoryBroker> for FramePublish {
/// #     type Live = FrameQueue;
/// #     async fn pair(self, _: &ConnectedMemoryBroker) -> Result<FrameQueue, PairError> {
/// #         Ok(FrameQueue)
/// #     }
/// # }
/// #
/// struct Mirror;
/// impl<A> Handle<Order, (), Outs<(A,)>> for Mirror
/// where
///     A: OutEntry<Audit, Wire: Publisher>,
/// {
///     async fn handle(
///         &self,
///         order: &Order,
///         outs: &Outs<(A,)>,
///         _: &mut Context<'_>,
///     ) -> Result<(), HandlerOutcome> {
///         let sent = outs.get(Audit).message(order).publish().await;
///         sent.map_err(|_| HandlerOutcome::retry())
///     }
/// }
///
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .with_broker(MemoryBroker::new(), |b| {
///             b.include(subscriber("orders", Mirror).build())
///                 .out(Audit, FramePublish)
///         })
/// }
/// # fn main() {
/// #     let _ = app();
/// # }
/// ```
///
/// Under one it does not:
///
/// ```compile_fail
/// # use std::error::Error;
/// # use std::io;
/// #
/// # use ruststream::memory::ConnectedMemoryBroker;
/// # use ruststream::memory::prelude::*;
/// # use ruststream::runtime::{Outgoing as Message, PublishLayer, PublishNext, PublishPipeline};
/// # use ruststream::{Bare, BytesMut, FromFramework, OutgoingMessage, PairError, PublishOutcome, Take};
/// # use serde::{Deserialize, Serialize};
/// #
/// # #[derive(Serialize, Deserialize, Outgoing, schemars::JsonSchema)]
/// # #[outgoing(name = "audit")]
/// # struct Order;
/// # #[derive(OutSlot)]
/// # #[publishes(Order)]
/// # struct Audit;
/// #
/// # #[derive(Clone)]
/// # struct FrameQueue;
/// # impl Publisher for FrameQueue {
/// #     type Payload = Bare<Take>;
/// #     type Error = io::Error;
/// #     type Options = ();
/// #     async fn send<'msg>(
/// #         &self,
/// #         _: OutgoingMessage<'msg, BytesMut>,
/// #         _: Option<&()>,
/// #         _: FromFramework,
/// #     ) -> PublishOutcome<'msg, io::Error, Bare<Take>> {
/// #         Ok(())
/// #     }
/// # }
/// # #[derive(Clone, Copy)]
/// # struct FramePublish;
/// # impl PublishPolicy<ConnectedMemoryBroker> for FramePublish {
/// #     type Live = FrameQueue;
/// #     async fn pair(self, _: &ConnectedMemoryBroker) -> Result<FrameQueue, PairError> {
/// #         Ok(FrameQueue)
/// #     }
/// # }
/// #
/// # #[derive(Clone)]
/// # struct Stamp;
/// # impl PublishLayer for Stamp {
/// #     async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
/// #         &'a self,
/// #         out: &'a mut Message<'_>,
/// #         next: PublishNext<'a, N, P>,
/// #     ) -> Result<(), Box<dyn Error + Send + Sync>> {
/// #         next.run(out).await
/// #     }
/// # }
/// #
/// struct Mirror;
/// impl<A> Handle<Order, (), Outs<(A,)>> for Mirror
/// where
///     A: OutEntry<Audit, Wire: Publisher>,
/// {
///     async fn handle(
///         &self,
///         order: &Order,
///         outs: &Outs<(A,)>,
///         _: &mut Context<'_>,
///     ) -> Result<(), HandlerOutcome> {
///         let sent = outs.get(Audit).message(order).publish().await;
///         sent.map_err(|_| HandlerOutcome::retry())
///     }
/// }
///
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .publish_layer(Stamp)
///         .with_broker(MemoryBroker::new(), |b| {
///             b.include(subscriber("orders", Mirror).build())
///                 .out(Audit, FramePublish)
///         })
/// }
/// # fn main() {
/// #     let _ = app();
/// # }
/// ```
#[doc(hidden)]
pub trait HeadersOptional: PublishLayer {}

impl<L: BarePublishLayer> HeadersOptional for L {}

#[diagnostic::do_not_recommend]
impl<L: HeadersOptional, Client, Position> ServesBare<Client, Position> for L {}

impl<Head, Tail, Client, Position> FitsLayers<PublishStack<Head, Tail>>
    for PayloadQueue<Client, Position>
where
    Head: ServesBare<Client, Position>,
    Self: FitsLayers<Tail>,
{
}

#[cfg(all(test, ruststream_alloc))]
mod tests {
    use super::short_name;

    #[test]
    fn a_layer_is_named_without_its_path_and_parameters() {
        assert_eq!(short_name("app::layers::Trace"), "Trace");
        assert_eq!(
            short_name("app::layers::Trace<other::Sink<core::fmt::Error>, u8>"),
            "Trace"
        );
        assert_eq!(short_name("Trace"), "Trace");
    }
}
