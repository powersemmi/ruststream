//! The opt-in dynamic publish middleware: a list decided at runtime, which boxes one future per layer
//! and so exists where there is a heap.

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::any::type_name;
use core::fmt;
use core::future::ready;

use ruststream_core::{MaybeSend, MaybeSendSync};
use thiserror::Error;

use super::{
    BareOutgoing, BarePublishLayer, BarePublishNext, HeadersOptional, Outgoing, PublishFut,
    PublishLayer, PublishNext, PublishPipeline,
};
use crate::lifecycle::BoxError;
use crate::{FromFramework, Lend, OutgoingFor, PublishMessageError, PublishOutcome, Publisher};

/// An object-safe publish middleware, for a [`PublishDynStack`].
///
/// The dynamic counterpart of [`PublishLayer`]: it cannot name the rest of the pipeline as a
/// type parameter (that is what keeps it object-safe and lets a heterogeneous, runtime-built list
/// live in one [`PublishDynStack`]), so it continues through the type-erased [`PublishDynNext`]
/// instead. Use it only when the middleware set is decided at runtime; otherwise a static
/// [`PublishLayer`] is zero-cost.
///
/// Every [`BarePublishLayer`] is one, so a layer that writes no header goes into a list as it is.
/// A layer that implements this trait itself needs headers: a list holding it needs publishers
/// that write them.
pub trait PublishDynLayer: MaybeSendSync {
    /// Handle the outgoing message, calling `next` to continue.
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishDynNext<'a>,
    ) -> PublishFut<'a>;

    /// The name of this layer where it needs headers, asked at startup, and again for each reply
    /// with ready bytes the list carries. Machinery.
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
    fn carries_headers(&self, destination: &str) -> bool;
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

    fn carries_headers(&self, destination: &str) -> bool {
        self.send.carries_headers(destination)
    }
}

/// A cursor over the rest of a [`PublishDynStack`], ending in the surrounding static pipeline.
///
/// Mirrors [`PublishNext`] for the dynamic list: [`run`](Self::run) advances to the next
/// [`PublishDynLayer`], or hands control back to the static chain once the list is exhausted.
pub struct PublishDynNext<'a> {
    rest: &'a [Arc<dyn PublishDynLayer>],
    tail: &'a dyn RestOfPipeline,
}

impl<'a> PublishDynNext<'a> {
    /// Runs the next dynamic middleware, or the surrounding static pipeline if the list is done.
    pub fn run(self, out: &'a mut Outgoing<'_>) -> PublishFut<'a> {
        match self.rest.split_first() {
            Some((middleware, rest)) => {
                let next = PublishDynNext {
                    rest,
                    tail: self.tail,
                };
                // As in a static stack: a layer that needs headers is left out of a reply with
                // ready bytes to a destination without them.
                if out.is_ready_reply()
                    && middleware.counts_on_headers().is_some()
                    && !next.tail.carries_headers(out.name())
                {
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
        let Self(PublishDynNext { rest, tail }) = *self;
        PublishDynNext { rest, tail }.run(out).await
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
/// A list of [`BarePublishLayer`]s serves queues with headers and without. A list holding a layer
/// that needs headers, over a queue without them, is refused when the app starts with an error
/// that names that layer. A reply that carries its own bytes is not refused: it leaves without the
/// list's header layers, and the app warns of it at startup.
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
pub struct PublishDynStack(Arc<[Arc<dyn PublishDynLayer>]>);

// Manual `Clone`: the field is an `Arc`, so a clone is a refcount bump regardless of the contents.
impl Clone for PublishDynStack {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl PublishDynStack {
    /// Builds a stack from a list of middleware, applied in iteration order (first runs outermost).
    #[must_use]
    pub fn new(middleware: impl IntoIterator<Item = Arc<dyn PublishDynLayer>>) -> Self {
        Self(middleware.into_iter().collect())
    }
}

impl fmt::Debug for PublishDynStack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishDynStack")
            .field("middleware", &self.0.len())
            .finish_non_exhaustive()
    }
}

impl HeadersOptional for PublishDynStack {}

impl PublishLayer for PublishDynStack {
    // What a list holds is a value, so the types let it over any queue and startup asks the list.
    const COUNTS_ON_HEADERS: bool = false;

    fn counts_on_headers(&self) -> Option<&'static str> {
        self.0.iter().find_map(|layer| layer.counts_on_headers())
    }

    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        // Held in this future, so the object-safe walker ends in it without a box of its own.
        let tail = StaticTail {
            pipeline: next.tail,
            send: next.send,
            options: next.options,
        };
        PublishDynNext {
            rest: &self.0,
            tail: &tail,
        }
        .run(out)
        .await
    }
}
