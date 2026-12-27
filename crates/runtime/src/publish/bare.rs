//! Publish layers that write no header.

use core::fmt;

#[cfg(not(ruststream_alloc))]
use ruststream_core::BufferFull;
use ruststream_core::{MaybeSend, MaybeSendSync, Publisher};

use super::pipeline::{PublishLayer, PublishNext, PublishPipeline};
use super::{Outgoing, OutgoingName};
use crate::PayloadBuf;
use crate::lifecycle::BoxError;

/// A message on its way out, for a layer that writes no header: its destination and payload, with
/// no way to a header.
///
/// Handed to [`BarePublishLayer::on_publish`] by value, and passed on to
/// [`BarePublishNext::run`].
pub struct BareOutgoing<'a, 'body>(&'a mut Outgoing<'body>);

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
pub struct BarePublishNext<'a, N, P: Publisher>(PublishNext<'a, N, P>);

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
/// # Examples
///
/// ```
/// # #[cfg(all(feature = "json", feature = "macros", feature = "memory"))]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::memory::prelude::*;
/// use ruststream::runtime::{BareOutgoing, BarePublishLayer, BarePublishNext, PublishPipeline};
/// use serde::{Deserialize, Serialize};
///
/// /// Frames every payload with a version byte.
/// #[derive(Clone)]
/// struct Versioned;
///
/// impl BarePublishLayer for Versioned {
///     async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
///         &'a self,
///         mut out: BareOutgoing<'a, '_>,
///         next: BarePublishNext<'a, N, P>,
///     ) -> Result<(), Box<dyn Error + Send + Sync>> {
///         let mut framed = vec![1];
///         framed.extend_from_slice(out.payload());
///         out.set_payload(framed.as_slice());
///         next.run(out).await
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
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .publish_layer(Versioned)
///         .with_broker(MemoryBroker::new(), |b| b.include(confirm))
/// }
/// # }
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

    fn counts_on_headers(&self) -> Option<&'static str> {
        None
    }
}
