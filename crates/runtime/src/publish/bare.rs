//! Publish layers that write no header.

use core::fmt;

#[cfg(not(ruststream_alloc))]
use ruststream_core::BufferFull;
use ruststream_core::{EnvelopeKind, MaybeSend, MaybeSendSync, PayloadForm, Publisher};

use super::pipeline::{PublishLayer, PublishNext, PublishPipeline};
use super::{Outgoing, OutgoingName, Transactional, TypedPublisher};
use crate::PayloadBuf;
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

/// Publish middleware that writes no header, so it runs over every publisher.
///
/// A layer that counts, refuses or changes the payload is written as one.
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

/// The layer's own name, without its path and parameters.
pub(super) fn short_name(full: &'static str) -> &'static str {
    let path = full.split_once('<').map_or(full, |(path, _)| path);
    path.rsplit_once("::").map_or(path, |(_, name)| name)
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
