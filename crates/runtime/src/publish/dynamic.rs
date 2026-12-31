//! The opt-in dynamic publish middleware: a list decided at runtime, which boxes one future per layer
//! and so exists where there is a heap.

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::any::type_name;
use core::fmt;
use core::future::ready;

use ruststream_core::{MaybeSend, MaybeSendSync};
use thiserror::Error;

use super::left_out::{LeftOut, Told, tell_publish};
use super::pipeline::takes_headers;
use super::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishFut, PublishLayer,
    PublishNext, PublishPipeline,
};
use crate::lifecycle::BoxError;
use crate::{
    EnvelopeKind, FromFramework, Lend, OutgoingFor, PayloadForm, PublishMessageError,
    PublishOutcome, Publisher,
};

/// An object-safe publish middleware, for a [`PublishDynStack`].
///
/// The dynamic counterpart of [`PublishLayer`]: it cannot name the rest of the pipeline as a
/// type parameter (that is what keeps it object-safe and lets a heterogeneous, runtime-built list
/// live in one [`PublishDynStack`]), so it continues through the type-erased [`PublishDynNext`]
/// instead. Use it only when the middleware set is decided at runtime; otherwise a static
/// [`PublishLayer`] is zero-cost.
///
/// Every [`BarePublishLayer`] is one, so a layer that writes no header goes into a list as it is.
/// A layer that implements this trait itself writes headers, and is left out where none are
/// kept.
pub trait PublishDynLayer: MaybeSendSync {
    /// Handle the outgoing message, calling `next` to continue.
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishDynNext<'a>,
    ) -> PublishFut<'a>;

    /// The name of this layer where it writes headers, so is left out where none are kept.
    /// Machinery.
    #[doc(hidden)]
    #[must_use]
    fn counts_on_headers(&self) -> Option<&'static str> {
        Some(type_name::<Self>())
    }
}

/// The static pipeline behind a list, as an object: the list's cursor names neither its type nor
/// the publisher's.
trait RestOfPipeline: MaybeSendSync {
    fn run<'b>(&'b self, out: &'b mut Outgoing<'_>) -> PublishFut<'b>;

    /// Whether what leaves for `destination` keeps headers.
    fn takes_headers(&self, out: &mut Outgoing<'_>) -> bool;

    /// Whether the publisher's type leaves it to the name whether headers are kept.
    fn headers_by_name(&self) -> bool;
}

struct StaticTail<'a, N, P: Publisher> {
    pipeline: &'a N,
    send: &'a P,
    options: Option<&'a P::Options>,
}

impl<N: PublishPipeline, P: Publisher> RestOfPipeline for StaticTail<'_, N, P> {
    fn run<'b>(&'b self, out: &'b mut Outgoing<'_>) -> PublishFut<'b> {
        Box::pin(self.pipeline.run(out, self.send, self.options))
    }

    fn takes_headers(&self, out: &mut Outgoing<'_>) -> bool {
        takes_headers(out, self.send)
    }

    fn headers_by_name(&self) -> bool {
        <<P::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS
    }
}

/// A cursor over the rest of a [`PublishDynStack`], ending in the surrounding static pipeline.
///
/// Mirrors [`PublishNext`] for the dynamic list: [`run`](Self::run) advances to the next
/// [`PublishDynLayer`], or hands control back to the static chain once the list is exhausted.
pub struct PublishDynNext<'a> {
    rest: &'a [Arc<dyn PublishDynLayer>],
    tail: &'a dyn RestOfPipeline,
    told: &'a Told,
    position: usize,
}

impl<'a> PublishDynNext<'a> {
    /// Runs the next dynamic middleware, or the surrounding static pipeline if the list is done.
    pub fn run(self, out: &'a mut Outgoing<'_>) -> PublishFut<'a> {
        match self.rest.split_first() {
            Some((middleware, rest)) => {
                let next = PublishDynNext {
                    rest,
                    tail: self.tail,
                    told: self.told,
                    position: self.position + 1,
                };
                // As in a static stack: a layer that needs headers is left out where the
                // destination keeps none.
                if let Some(layer) = middleware.counts_on_headers()
                    && !next.tail.takes_headers(out)
                {
                    if next.tail.headers_by_name() {
                        tell_publish(self.told, self.position, layer, out.name());
                    }
                    return next.run(out);
                }
                middleware.on_publish(out, next)
            }
            None => self.tail.run(out),
        }
    }
}

impl fmt::Debug for PublishDynNext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishDynNext")
            .field("remaining", &self.rest.len())
            .finish_non_exhaustive()
    }
}

/// A list behind one of its layers, as the pipeline a [`BarePublishLayer`] continues.
struct RestOfList<'a>(PublishDynNext<'a>);

impl PublishPipeline for RestOfList<'_> {
    async fn run<'b, P: Publisher>(
        &'b self,
        out: &'b mut Outgoing<'_>,
        _send: &'b P,
        _options: Option<&'b P::Options>,
    ) -> Result<(), BoxError> {
        let Self(PublishDynNext {
            rest,
            tail,
            told,
            position,
        }) = *self;
        PublishDynNext {
            rest,
            tail,
            told,
            position,
        }
        .run(out)
        .await
    }
}

// The cursor of a `BarePublishLayer` is generic over the publisher of a static pipeline. A listed
// layer stands before a pipeline whose publisher type is erased, and `RestOfList` sends through
// that one, so this publisher only fills the parameter and is never called.
#[derive(Clone)]
struct Unsent;

#[derive(Debug, Error)]
#[error("a listed publish layer's cursor sends through the list alone")]
struct NotSent;

impl Publisher for Unsent {
    type Payload = Lend;
    type Error = NotSent;
    type Options = ();

    fn send<'msg>(
        &self,
        _msg: OutgoingFor<'msg, Lend>,
        _options: Option<&()>,
        _by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, NotSent, Lend>> + MaybeSend {
        ready(Err(PublishMessageError::new(NotSent)))
    }
}

#[diagnostic::do_not_recommend]
impl<Layer: BarePublishLayer> PublishDynLayer for Layer {
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishDynNext<'a>,
    ) -> PublishFut<'a> {
        Box::pin(async move {
            let rest = RestOfList(next);
            let next = BarePublishNext(PublishNext {
                tail: &rest,
                send: &Unsent,
                options: None,
            });
            BarePublishLayer::on_publish(self, BareOutgoing(out), next).await
        })
    }

    fn counts_on_headers(&self) -> Option<&'static str> {
        None
    }
}

/// A single static [`PublishLayer`] wrapping a runtime-built, frozen list of
/// [`PublishDynLayer`].
///
/// The publish-side counterpart of the consume-side [`DynStack`](crate::DynStack): the opt-in
/// escape hatch for a middleware set decided at runtime (from config, a loop, feature flags) that
/// therefore cannot be a compile-time [`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer) chain.
/// Add it like any other middleware: a publish through it pays one boxed future per listed layer
/// and one more for the static pipeline behind the list.
///
/// Where the destination keeps no headers, the listed layers that write them are left out and the
/// [`BarePublishLayer`]s of the list run; the app warns of each one left out at startup.
///
/// ```
/// # #[cfg(feature = "json")]
/// # {
/// use std::sync::Arc;
/// use ruststream::runtime::{PublishDynLayer, PublishDynStack};
///
/// fn stack(
///     middleware: Vec<Arc<dyn PublishDynLayer>>,
/// ) -> PublishDynStack {
///     PublishDynStack::new(middleware)
/// }
/// # }
/// ```
pub struct PublishDynStack {
    layers: Arc<[Arc<dyn PublishDynLayer>]>,
    told: Told,
}

// Manual `Clone`: the list is an `Arc`, so a clone is a refcount bump regardless of the contents.
impl Clone for PublishDynStack {
    fn clone(&self) -> Self {
        Self {
            layers: Arc::clone(&self.layers),
            told: self.told.clone(),
        }
    }
}

impl PublishDynStack {
    /// Tells of every header layer of the list, over a publisher whose type has no headers and
    /// which startup told nothing about.
    #[cold]
    fn tell_bare(&self, destination: &str) {
        for (position, layer) in self.layers.iter().enumerate() {
            if let Some(name) = layer.counts_on_headers() {
                tell_publish(&self.told, position, name, destination);
            }
        }
        // A list with no header layer is not walked again.
        self.told.mark();
    }

    /// Builds a stack from a list of middleware, applied in iteration order (first runs outermost).
    #[must_use]
    pub fn new(middleware: impl IntoIterator<Item = Arc<dyn PublishDynLayer>>) -> Self {
        Self {
            layers: middleware.into_iter().collect(),
            told: Told::new(),
        }
    }
}

impl fmt::Debug for PublishDynStack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishDynStack")
            .field("middleware", &self.layers.len())
            .finish_non_exhaustive()
    }
}

impl PublishLayer for PublishDynStack {
    // The list leaves its header layers out one by one.
    const COUNTS_ON_HEADERS: bool = false;

    fn warn_left_out(&self, _told: &Told, left: LeftOut<'_>) {
        for (position, layer) in self.layers.iter().enumerate() {
            if let Some(name) = layer.counts_on_headers() {
                left.tell(&self.told, position, name);
            }
        }
    }

    fn separate_told(&mut self) {
        self.told.separate();
    }

    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        if !<<P::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS
            && self.told.is_empty()
        {
            self.tell_bare(out.name());
        }
        // Held in this future, so the object-safe walker ends in it without a box of its own.
        let tail = StaticTail {
            pipeline: next.tail,
            send: next.send,
            options: next.options,
        };
        PublishDynNext {
            rest: &self.layers,
            tail: &tail,
            told: &self.told,
            position: 0,
        }
        .run(out)
        .await
    }
}
