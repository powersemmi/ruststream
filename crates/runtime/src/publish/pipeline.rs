//! The publish pipeline: the static layer chain and its opt-in dynamic counterpart.

use core::any::type_name;
use core::fmt;
use futures::future::Either;
use ruststream_core::diag::warn;
use ruststream_core::{MaybeSend, MaybeSendSync, MaybeSync, Places};

use super::bare::keeps_headers;
use super::base::{base_for, settle_base};
use super::left_out::{LeftOut, Told, tell_publish};
use super::{Outgoing, PipelinePublishError};
use crate::lifecycle::BoxError;
use crate::publish_failure::{Refusal, Returned};
#[cfg(feature = "testing")]
use crate::testing::coordinator::PipelinePublish;
use crate::{
    EnvelopeKind, FromFramework, HeaderSet, OutgoingMessage, PayloadForm, Publisher, Serialized,
};

/// A static publish pipeline: an around-style chain of [`PublishLayer`] ending in
/// the broker send.
///
/// The publish-side analog of the consume-side static [`Stack`](crate::Stack) /
/// [`Identity`](crate::Identity): the
/// publish layers of the app
/// ([`RustStream::publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
/// and of a router ([`Router::publish_layer`](crate::Router::publish_layer)) compose into a
/// concrete type, so
/// the default path ([`PublishIdentity`], no middleware) is a zero-cost direct send with no `dyn`
/// dispatch. You rarely name this trait; it is built for you. (A runtime-composed escape hatch, the
/// publish counterpart of [`DynStack`](crate::DynStack), can be layered in later without changing
/// this contract.)
pub trait PublishPipeline: MaybeSendSync {
    /// Runs `out` through the remaining middleware, then sends it via `send` with the broker's
    /// per-message settings the call site adjusted (`None` on a reply, which has no call site).
    fn run<'a, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a;

    /// Whether some layer of this chain needs headers. Machinery.
    #[doc(hidden)]
    const COUNTS_ON_HEADERS: bool = false;

    /// Warns of each layer of this chain that `send` and the destination leave out of what
    /// `left` names. Asked at startup.
    #[doc(hidden)]
    fn warn_left_out<P: Publisher>(&self, send: &P, left: LeftOut<'_>) {
        let _ = (send, left);
    }

    /// Gives this chain a memory of its own of what its layers were told, apart from the chain it
    /// was cloned from. Machinery.
    #[doc(hidden)]
    fn separate_told(&mut self) {}

    /// The error a retry or dead-letter copy reports for `error`, which [`run`](Self::run)
    /// returned: `.error` reads the publisher's own where no layer runs, and a
    /// [`PipelinePublishError`] where one does.
    #[doc(hidden)]
    #[must_use]
    fn copy_error(error: BoxError) -> BoxError {
        error
    }

    /// Sends a reply that carries its own bytes: through the layers, or straight to `send` where
    /// none runs, with no message built. A reply that writes its bytes writes them into `encode`.
    ///
    /// The publisher's base headers go with it where `destination` keeps headers, and a refusal
    /// moves the message into one of `places`, carrying it as the layers left it.
    #[doc(hidden)]
    fn send_ready<'a, 'p: 'a, P: Publisher, Reply: Serialized + MaybeSync>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        reply: &'a Reply,
        encode: <P::Payload as PayloadForm>::Encode<'a>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a {
        async move {
            let payload = ready_payload::<P, _>(reply, encode)?;
            let (base, laid) =
                base_for::<P::Payload>(send.base_headers(), || send.carries_headers(destination));
            let headers = base.cloned().unwrap_or_else(HeaderSet::new);
            let mut out =
                <P::Payload as PayloadForm>::rebuilt(destination.into(), payload, headers);
            out.seed_base(laid);
            let sent = self.run(&mut out, send, None).await;
            sent.map_err(|err| Refusal::of(err, &mut out, places).sent_to(destination, out.name()))
        }
    }

    /// Sends one retry or dead-letter copy a mount kept: through the layers, or straight to
    /// `send` where none runs, with no message built.
    ///
    /// A refused copy moves into one of `places`, carrying the message as the layers left it.
    #[doc(hidden)]
    fn send_copy<'a, 'p: 'a, P: Publisher>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        payload: <P::Payload as PayloadForm>::Form<'a>,
        headers: HeaderSet,
        options: Option<&'a P::Options>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a {
        async move {
            let mut out =
                <P::Payload as PayloadForm>::rebuilt(destination.into(), payload, headers);
            out.mark_copy();
            // The copy was kept with the constants its name takes; a layer may still rename it.
            let (_, laid) =
                base_for::<P::Payload>(send.base_headers(), || send.carries_headers(destination));
            out.seed_base(laid);
            let sent = self.run(&mut out, send, options).await;
            sent.map_err(|error| {
                let refused = Refusal::of(Self::copy_error(error), &mut out, places);
                Refusal::from_sink(refused.into_sink(out.name(), |error| error))
            })
        }
    }
}

/// Whether the message's destination keeps headers: the publisher is asked only where its type
/// does not say, and once per message.
pub(super) fn takes_headers<P: Publisher>(out: &mut Outgoing<'_>, send: &P) -> bool {
    <<P::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS
        && out.destination_keeps_headers(|destination| send.carries_headers(destination))
}

/// The bytes of `reply` in the form the publisher `P` declares. A reply that holds them leaves
/// `encode` untouched.
fn ready_payload<'a, 'p, P: Publisher, Reply: Serialized>(
    reply: &'a Reply,
    encode: <P::Payload as PayloadForm>::Encode<'a>,
) -> Result<<P::Payload as PayloadForm>::Form<'a>, Refusal<'p>> {
    <P::Payload as PayloadForm>::serialized(reply, encode)
        .map_err(|err| Refusal::new(BoxError::from(err)))
}

/// The last step of a typed publish: how the message reaches the leaf publisher `P`.
///
/// Every [`PublishPipeline`] is one for every [`Publisher`], through a forwarding impl whose
/// future is the pipeline's own, so the multi-thread runner's publish stays `Send`. The pipeline
/// of a [`Router::local`](crate::Router::local) chain is one for every
/// [`Publisher`](crate::Publisher). Machinery; never named directly.
#[doc(hidden)]
pub(crate) trait SendThrough<P: Publisher>: MaybeSync + MountPath {
    /// [`PublishPipeline::warn_left_out`] of the chain publishes go through.
    fn tell_left_out<Q: Publisher>(&self, send: &Q, left: LeftOut<'_>);

    /// Sends `out` to `send` with the per-message settings the call site adjusted.
    fn send_through<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a;

    /// Sends a reply that carries its own bytes to `destination`.
    fn send_ready<'a, 'p: 'a, Reply: Serialized + MaybeSync>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        reply: &'a Reply,
        encode: <P::Payload as PayloadForm>::Encode<'a>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a;
}

impl<Pipeline: PublishPipeline, P: Publisher> SendThrough<P> for Pipeline {
    fn tell_left_out<Q: Publisher>(&self, send: &Q, left: LeftOut<'_>) {
        self.warn_left_out(send, left);
    }

    #[inline]
    fn send_through<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a {
        self.run(out, send, options)
    }

    #[inline]
    fn send_ready<'a, 'p: 'a, Reply: Serialized + MaybeSync>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        reply: &'a Reply,
        encode: <P::Payload as PayloadForm>::Encode<'a>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a {
        PublishPipeline::send_ready(self, send, destination, reply, encode, places)
    }
}

/// The terminal [`PublishPipeline`]: no middleware, just the broker send. The default where
/// neither the app ([`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
/// nor the router ([`Router::publish_layer`](crate::Router::publish_layer)) adds a layer.
#[derive(Debug, Clone, Copy, Default)]
pub struct PublishIdentity;

impl PublishPipeline for PublishIdentity {
    async fn send_ready<'a, 'p: 'a, P: Publisher, Reply: Serialized + MaybeSync>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        reply: &'a Reply,
        encode: <P::Payload as PayloadForm>::Encode<'a>,
        places: Places<'p>,
    ) -> Result<(), Refusal<'p>> {
        let payload = ready_payload::<P, _>(reply, encode)?;
        let (base, _) =
            base_for::<P::Payload>(send.base_headers(), || send.carries_headers(destination));
        let msg = match base {
            None => OutgoingMessage::with_payload(destination, payload),
            #[cfg(ruststream_alloc)]
            Some(base) => OutgoingMessage::assembled(destination, payload, base.clone()),
            // The publisher holds its base, and the message borrows it there.
            #[cfg(not(ruststream_alloc))]
            Some(base) => OutgoingMessage::assembled(destination, payload, base),
        };
        #[cfg(feature = "testing")]
        let recorded = PipelinePublish::capture::<_, P::Options>(&msg, None);
        let outcome = send.send(msg, None, FromFramework::__VALUE).await;
        #[cfg(feature = "testing")]
        if outcome.is_ok() {
            recorded.sent().await;
        }
        outcome.map_err(|failed| Refusal::returned::<P::Payload>(failed, places))
    }

    async fn send_copy<'a, 'p: 'a, P: Publisher>(
        &'a self,
        send: &'a P,
        destination: &'a str,
        payload: <P::Payload as PayloadForm>::Form<'a>,
        headers: HeaderSet,
        options: Option<&'a P::Options>,
        places: Places<'p>,
    ) -> Result<(), Refusal<'p>> {
        #[cfg(ruststream_alloc)]
        let msg = OutgoingMessage::assembled(destination, payload, headers);
        // The copy's map lies in this publish's state, and the message borrows it there.
        #[cfg(not(ruststream_alloc))]
        let msg = OutgoingMessage::assembled(
            destination,
            <P::Payload as PayloadForm>::shortened(payload),
            &headers,
        );
        send.send(msg, options, FromFramework::__VALUE)
            .await
            .map_err(|failed| Refusal::returned::<P::Payload>(failed, places))
    }

    async fn run<'a, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> Result<(), BoxError> {
        // The original of a copy is already dropped, so a refusal over a header a layer wrote would
        // lose the message.
        if out.is_copy() && !out.headers().is_empty() && !send.carries_headers(out.name()) {
            warn!(
                target: "ruststream::dispatch",
                destination = %out.name(),
                "this destination takes no headers: the copy is sent without the headers a publish \
                 layer left on it",
            );
            *out.headers_mut() = HeaderSet::new();
        }
        settle_base(out, send);
        #[cfg(feature = "testing")]
        let copy = out.is_copy();
        // The broker is the last reader of this message, so what the stages produced travels
        // into it in the form the publisher declared, and the map they filled moves with it.
        let msg = <P::Payload as PayloadForm>::leaving(&mut *out);
        #[cfg(feature = "testing")]
        let recorded = PipelinePublish::capture(&msg, options).of_copy(copy);
        // A refusal puts the message back into `out`, so the caller reads what was sent.
        let result = send
            .send(msg, options, FromFramework::__VALUE)
            .await
            .map_err(Returned::of::<P::Payload>)
            .map_err(|returned| returned.restore::<P::Payload>(out));
        #[cfg(feature = "testing")]
        if result.is_ok() {
            recorded.sent().await;
        }
        result
    }
}

/// Prepends a [`PublishLayer`] `Head` to a [`PublishPipeline`] `Tail`. Built by
/// [`RustStream::publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer)
/// and [`Router::publish_layer`](crate::Router::publish_layer); you rarely name it directly.
#[derive(Debug, Clone, Default)]
pub struct PublishStack<Head, Tail> {
    head: Head,
    tail: Tail,
    told: Told,
}

impl<Head, Tail> PublishStack<Head, Tail> {
    /// Composes `head` in front of `tail`.
    #[doc(hidden)]
    pub fn new(head: Head, tail: Tail) -> Self {
        Self {
            head,
            tail,
            told: Told::new(),
        }
    }
}

impl<Head: PublishLayer, Tail: PublishPipeline> PublishPipeline for PublishStack<Head, Tail> {
    const COUNTS_ON_HEADERS: bool = Head::COUNTS_ON_HEADERS || Tail::COUNTS_ON_HEADERS;

    fn warn_left_out<P: Publisher>(&self, send: &P, left: LeftOut<'_>) {
        if !keeps_headers(send, left.destination()) {
            self.head.warn_left_out(&self.told, left);
        }
        self.tail.warn_left_out(send, left);
    }

    fn separate_told(&mut self) {
        self.told.separate();
        self.head.separate_told();
        self.tail.separate_told();
    }

    fn copy_error(error: BoxError) -> BoxError {
        BoxError::from(PipelinePublishError(error))
    }

    fn run<'a, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        send: &'a P,
        options: Option<&'a P::Options>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a {
        // The constant comes first: a chain of layers that need no headers asks nothing.
        if Head::COUNTS_ON_HEADERS && !takes_headers(out, send) {
            // Where the publisher's type has no headers every destination is alike, so the
            // layer is told of once, by the startup or by the first publish.
            if <<P::Payload as PayloadForm>::Envelope as EnvelopeKind>::CARRIES_HEADERS
                || self.told.is_empty()
            {
                tell_publish(&self.told, 0, type_name::<Head>(), out.name());
            }
            Either::Left(self.tail.run(out, send, options))
        } else {
            Either::Right(self.head.on_publish(
                out,
                PublishNext {
                    tail: &self.tail,
                    send,
                    options,
                },
            ))
        }
    }
}

/// A publish chain that can be laid over another: how a router's own layers run ahead of the ones
/// it is mounted under. Machinery.
#[doc(hidden)]
pub trait OverPipeline {
    /// This chain's layers in front of `Tail`.
    type Over<Tail: PublishPipeline + Clone + MaybeSend + 'static>: PublishPipeline
        + Clone
        + MaybeSend
        + 'static;

    /// Lays this chain's layers in front of `tail`.
    fn over<Tail: PublishPipeline + Clone + MaybeSend + 'static>(
        &self,
        tail: &Tail,
    ) -> Self::Over<Tail>;
}

impl OverPipeline for PublishIdentity {
    type Over<Tail: PublishPipeline + Clone + MaybeSend + 'static> = Tail;

    fn over<Tail: PublishPipeline + Clone + MaybeSend + 'static>(&self, tail: &Tail) -> Tail {
        tail.clone()
    }
}

impl<Head, Rest> OverPipeline for PublishStack<Head, Rest>
where
    Head: PublishLayer + Clone + MaybeSend + 'static,
    Rest: OverPipeline,
{
    type Over<Tail: PublishPipeline + Clone + MaybeSend + 'static> =
        PublishStack<Head, Rest::Over<Tail>>;

    fn over<Tail: PublishPipeline + Clone + MaybeSend + 'static>(
        &self,
        tail: &Tail,
    ) -> Self::Over<Tail> {
        PublishStack::new(self.head.clone(), self.tail.over(tail))
    }
}

/// The pipeline one mount publishes through: a clone of `pipeline`, which remembers by itself what
/// its layers were told.
// Forced: left to the inliner, the call changes how the subscription's dispatch loop is compiled,
// which costs a slot publish with no layer 12 instructions a message.
#[inline(always)]
#[allow(clippy::inline_always)]
pub(crate) fn for_mount<Pipeline: PublishPipeline + Clone>(pipeline: &Pipeline) -> Pipeline {
    let mut own = pipeline.clone();
    own.separate_told();
    own
}

/// A publish path a slot is wired over, which the wiring gives a memory of its own of what its
/// layers were told. Machinery.
#[doc(hidden)]
pub trait MountPath {
    /// [`PublishPipeline::separate_told`] of the chain.
    fn take_own_told(&mut self);
}

impl<Pipeline: PublishPipeline> MountPath for Pipeline {
    fn take_own_told(&mut self) {
        self.separate_told();
    }
}

/// Middleware that transforms (or observes) an [`Outgoing`] message before it is published.
///
/// Each middleware inspects / mutates `out`, then calls [`PublishNext::run`] to continue; the chain
/// ends in the actual broker publish. Static (no `dyn` dispatch): a middleware is generic over the
/// rest of the pipeline `N`, so the whole chain monomorphizes. Added app-wide with
/// [`RustStream::publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer),
/// or to one router with [`Router::publish_layer`](crate::Router::publish_layer).
///
/// A `PublishLayer` writes headers. It runs where the messages of a publisher have headers, and is
/// left out where they have none: the publisher is [`Bare`](crate::Bare), or its
/// [`carries_headers`](Publisher::carries_headers) answers no for the destination. A layer that is
/// left out does not run: it neither counts nor refuses nor changes the message. The other layers
/// run.
///
/// The choice is made for each publisher, not for each subscription. The destination is the one the
/// message has when it reaches the layer. The app warns of each layer and destination left out: at
/// startup what is known when a subscription opens, and otherwise at the first such publish.
/// Where the names differ per message, one publish path (the replies, the copies or a slot of a
/// subscription) warns of a layer for four destinations and no more. Without `alloc`, each clone
/// of a slot warns by itself.
///
/// A service generic over its broker adds a publish layer with no extra bound. Over a broker
/// whose publishers write no headers, its header layers are left out.
///
/// A layer that writes no header (it counts, refuses or changes the payload) is written as a
/// [`BarePublishLayer`](crate::BarePublishLayer), which runs over every publisher.
///
/// Set a header where the message has none, so that a retry copy or a dead letter keeps the one it
/// came with.
///
/// # Examples
///
/// ```
/// use std::error::Error;
///
/// use ruststream::memory::prelude::*;
/// use ruststream::runtime::{Outgoing as Message, PublishLayer, PublishNext, PublishPipeline};
/// use serde::{Deserialize, Serialize};
///
/// /// Names the sending service in a header of a message that names none.
/// #[derive(Clone)]
/// struct FromService;
///
/// impl PublishLayer for FromService {
///     async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
///         &'a self,
///         out: &'a mut Message<'_>,
///         next: PublishNext<'a, N, P>,
///     ) -> Result<(), Box<dyn Error + Send + Sync>> {
///         if !out.headers().contains("x-service") {
///             out.headers_mut().insert("x-service", "orders");
///         }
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
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("orders", "0.1.0"))
///         .publish_layer(FromService)
///         .with_broker(MemoryBroker::new(), |b| b.include(confirm))
/// }
/// # fn main() {}
/// ```
pub trait PublishLayer: MaybeSendSync {
    /// Handle the outgoing message, calling `next` to continue the pipeline.
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a;

    /// Whether this layer writes headers, so is left out where none are kept. Machinery.
    #[doc(hidden)]
    const COUNTS_ON_HEADERS: bool = true;

    /// Warns of what of this layer is left out of what `left` names, where no headers are kept.
    /// `told` is where the stack that holds the layer remembers it. Machinery.
    #[doc(hidden)]
    fn warn_left_out(&self, told: &Told, left: LeftOut<'_>) {
        if Self::COUNTS_ON_HEADERS {
            left.tell(told, 0, type_name::<Self>());
        }
    }

    /// Gives what this layer holds of what it was told a memory of its own. Machinery.
    #[doc(hidden)]
    fn separate_told(&mut self) {}
}

/// A cursor over the rest of the publish pipeline, ending in the broker send. Handed to a
/// [`PublishLayer`]; call [`run`](Self::run) to continue.
pub struct PublishNext<'a, N, P: Publisher> {
    pub(super) tail: &'a N,
    pub(super) send: &'a P,
    pub(super) options: Option<&'a P::Options>,
}

impl<'a, N: PublishPipeline, P: Publisher> PublishNext<'a, N, P> {
    /// Runs the rest of the pipeline (the remaining middleware, then the send).
    pub fn run(
        self,
        out: &'a mut Outgoing<'_>,
    ) -> impl Future<Output = Result<(), BoxError>> + MaybeSend + 'a {
        self.tail.run(out, self.send, self.options)
    }

    /// Whether what leaves for `destination` keeps headers, as the publisher at the end of the
    /// pipeline answers. Machinery.
    #[doc(hidden)]
    #[must_use]
    pub fn carries_headers(&self, destination: &str) -> bool {
        self.send.carries_headers(destination)
    }
}

impl<N, P: Publisher> fmt::Debug for PublishNext<'_, N, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublishNext").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(ruststream_alloc)]
    mod copies {
        use core::future::ready;
        use core::sync::atomic::{AtomicUsize, Ordering};

        use std::sync::Mutex;

        use alloc::sync::Arc;
        use ruststream_core::{MaybeSend, Places};
        use thiserror::Error;

        use super::super::{BoxError, Outgoing, PublishIdentity, PublishLayer, PublishNext};
        use super::super::{PublishPipeline, PublishStack, Publisher};
        use crate::{
            FromFramework, HeaderSet, Lend, OutgoingFor, PublishMessageError, PublishOutcome,
        };

        #[derive(Debug, Error)]
        #[error("no room for headers")]
        struct NoRoom;

        /// Refuses headers on a `bare.` name and counts what it sent.
        #[derive(Clone, Default)]
        struct ByName(Arc<AtomicUsize>);

        impl Publisher for ByName {
            type Payload = Lend;
            type Error = NoRoom;
            type Options = ();

            fn send<'msg>(
                &self,
                msg: OutgoingFor<'msg, Lend>,
                _options: Option<&()>,
                _by: FromFramework,
            ) -> impl Future<Output = PublishOutcome<'msg, NoRoom, Lend>> + MaybeSend {
                if !self.carries_headers(msg.name()) && !msg.headers().is_empty() {
                    return ready(Err(PublishMessageError::new(NoRoom)));
                }
                self.0.fetch_add(1, Ordering::Relaxed);
                ready(Ok(()))
            }

            fn carries_headers(&self, destination: &str) -> bool {
                !destination.starts_with("bare.")
            }
        }

        /// Writes a header and sends the message to a name without them.
        struct ToBare;

        impl PublishLayer for ToBare {
            async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
                &'a self,
                out: &'a mut Outgoing<'_>,
                next: PublishNext<'a, N, P>,
            ) -> Result<(), BoxError> {
                out.headers_mut().insert("x", "1");
                out.set_name("bare.jobs");
                next.run(out).await
            }
        }

        #[tokio::test]
        async fn a_kept_copy_a_layer_sends_to_a_bare_name_leaves_as_its_payload() {
            let publisher = ByName::default();
            let pipeline = PublishStack::new(ToBare, PublishIdentity);
            let sent = pipeline
                .send_copy(
                    &publisher,
                    "jobs",
                    b"job",
                    HeaderSet::new(),
                    None,
                    Places::none(),
                )
                .await;
            assert!(sent.is_ok());
            assert_eq!(publisher.0.load(Ordering::Relaxed), 1);
        }

        /// [`ByName`] with a constant, keeping the last headers it sent.
        #[derive(Clone)]
        struct Based(HeaderSet, Arc<Mutex<HeaderSet>>);

        impl Publisher for Based {
            type Payload = Lend;
            type Error = NoRoom;
            type Options = ();

            fn send<'msg>(
                &self,
                msg: OutgoingFor<'msg, Lend>,
                _options: Option<&()>,
                _by: FromFramework,
            ) -> impl Future<Output = PublishOutcome<'msg, NoRoom, Lend>> + MaybeSend {
                *self.1.lock().expect("not poisoned") = msg.headers().clone();
                ready(Ok(()))
            }

            fn base_headers(&self) -> Option<&HeaderSet> {
                Some(&self.0)
            }

            fn carries_headers(&self, destination: &str) -> bool {
                !destination.starts_with("bare.")
            }
        }

        /// Sends the message to a name with headers.
        struct ToKept;

        impl PublishLayer for ToKept {
            const COUNTS_ON_HEADERS: bool = false;

            async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
                &'a self,
                out: &'a mut Outgoing<'_>,
                next: PublishNext<'a, N, P>,
            ) -> Result<(), BoxError> {
                out.set_name("jobs");
                next.run(out).await
            }
        }

        #[tokio::test]
        async fn a_kept_copy_a_layer_moves_from_a_bare_name_takes_the_constants() {
            let mut base = HeaderSet::new();
            base.insert("tenant", "acme");
            let publisher = Based(base, Arc::default());
            let pipeline = PublishStack::new(ToKept, PublishIdentity);
            let sent = pipeline
                .send_copy(
                    &publisher,
                    "bare.jobs",
                    b"job",
                    HeaderSet::new(),
                    None,
                    Places::none(),
                )
                .await;
            assert!(sent.is_ok());
            let headers = publisher.1.lock().expect("not poisoned");
            assert_eq!(headers.get_str("tenant"), Some("acme"));
        }

        #[tokio::test]
        async fn any_other_publish_to_a_bare_name_is_refused_with_its_headers() {
            let publisher = ByName::default();
            let pipeline = PublishStack::new(ToBare, PublishIdentity);
            let mut out = Outgoing::new("jobs", b"job".as_slice());
            assert!(pipeline.run(&mut out, &publisher, None).await.is_err());
            assert_eq!(publisher.0.load(Ordering::Relaxed), 0);
        }
    }
}
