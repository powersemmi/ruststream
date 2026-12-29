//! Startup injections: handler parameters resolved once per subscription at startup.
//!
//! `#[subscriber("in")] async fn f(msg: &T, Out(out): Out<impl Publisher>)` declares parameters
//! the runtime prepares before the first delivery: an injected publisher pairs against the
//! connected broker from the policy attached at the include site
//! (`b.include(f).out(marker, policy)`). Every such parameter implements [`FromStartup`], the
//! definition carries them as one tuple ([`InjectDef::Injections`]) resolved
//! element-by-element against a matching extra tuple, and a single handler adapter serves
//! every combination - fully monomorphized, nothing to check on the hot path.

// The shared body serves the local contract, whose futures carry no Send.
#![allow(clippy::future_not_send)]

#[cfg(ruststream_alloc)]
use alloc::borrow::ToOwned;
#[cfg(ruststream_alloc)]
use alloc::string::String;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
use core::fmt;
use core::future::ready;
use core::marker::PhantomData;
use ruststream_core::{MaybeSend, MaybeSendSync, MaybeSync};
#[cfg(ruststream_alloc)]
use thiserror::Error;

use crate::lifecycle::BoxError;
#[cfg(ruststream_alloc)]
use crate::publish::LayerNeedsHeadersError;
use crate::redelivery::startup_failure;
use crate::{Broker, Connected, PairError, Settle};

use super::context::Context;
use super::dispatch::Workers;
use super::failure::{FailurePolicies, FailurePolicy};
use super::handler::{Handler, HandlerOutcome};
use super::input::{InputKind, Materialize};
#[cfg(ruststream_alloc)]
use super::metadata::{HandlerMetadata, OutgoingMessageMetadata};
use super::slot::DefaultSlot;
use super::typed::{refused, unmaterialized};

/// The marker a handler signature uses to receive an injected publisher:
/// `Out(out): Out<impl Publisher>` binds `out` to a live publisher inside the body.
///
/// The publisher type is not named in the signature: the handler states the broker capability it
/// needs (`impl Publisher`, `impl TransactionalPublisher`, `impl OwnedTransactions`,
/// `impl Requester`, or a broker-defined trait) and the concrete type is inferred from the
/// policy attached at the include site (`b.include(f).out(marker, policy)`), so the same handler mounts
/// on a production broker and on its in-process test transport unchanged. A handler taking
/// several publishers names a slot marker per parameter (`Out<impl Publisher, MySlot>`, see
/// [`OutSlot`](super::OutSlot)) and the include site binds each with `.out(marker, policy)`,
/// in any order.
///
/// An optional third position declares the message set the handler publishes, which the publish
/// builder ([`message`](super::Slot::message), destinations from each type's
/// `#[derive(Outgoing)]` declaration) is checked against:
///
/// - `Out<impl Publisher>` / `Out<impl Publisher, Events>` / `Out<impl Publisher, Events, ()>`
///   - unrestricted: any declared message the handler names;
/// - `Out<impl Publisher, Events, ChunkDone>` - one declared type (a `#[derive(Outgoing)]` type
///   declares itself);
/// - `Out<impl Publisher, Events, (ChunkDone, Progress)>` - a list of declared types;
/// - `Out<impl Publisher, Events, SendSet>` - a `#[derive(OutMessages)]` enum whose variants'
///   models are the declared set.
///
/// The value the body receives is the arena entry for the parameter's marker
/// ([`Slot`](super::Slot)), paired by the runtime at startup, so it is live by construction;
/// handlers never see a "not connected" state. The type itself is pure signature vocabulary:
/// the `#[subscriber]` expansion reads the declaration and binds the entry, and no value of
/// this type is ever constructed.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::runtime::{HandlerOutcome, Out};
/// use ruststream::{Outgoing, Publisher, subscriber};
/// # #[derive(serde::Deserialize)]
/// # struct Event { id: u64 }
///
/// #[derive(Outgoing, serde::Serialize)]
/// #[outgoing(name = "out")]
/// struct Forwarded {
///     id: u64,
/// }
///
/// #[subscriber("ingress")]
/// async fn forward(event: &Event, Out(out): Out<impl Publisher>) -> HandlerOutcome {
///     if out.message(&Forwarded { id: event.id }).publish().await.is_err() {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
/// # }
/// ```
///
/// A handler with two publishers names a slot marker for each, and the mount site binds both:
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// #[outgoing(name = "orders.confirmed")]
/// struct Confirmed {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Audit {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Confirmed)]
/// struct Orders;
///
/// #[derive(OutSlot)]
/// #[publishes(Audit)]
/// struct Trail;
///
/// #[subscriber("orders.incoming")]
/// async fn route(
///     event: &Confirmed,
///     Out(orders): Out<impl Publisher, Orders>,
///     Out(trail): Out<impl Publisher, Trail>,
/// ) -> HandlerOutcome {
///     // `Confirmed` fixes its destination; `Audit` leaves it to the call.
///     if orders.message(event).publish().await.is_err()
///         || trail
///             .message(&Audit { id: event.id })
///             .to("audit")
///             .publish()
///             .await
///             .is_err()
///     {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(route)
///             .out(Orders, Publish)
///             .out(Trail, Publish)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug)]
pub struct Out<P, M = DefaultSlot, Body = ()>(OutVocabulary<P, M, Body>);

/// The phantom carrying the [`Out`] marker's declared positions.
type OutVocabulary<P, M, Body> = PhantomData<fn() -> (P, M, Body)>;

/// A slot's publisher that could not be paired at startup: the slot and the cause, with the pairing
/// failure as its source.
#[cfg(ruststream_alloc)]
#[derive(Debug, Error)]
// The cause is in the text as well as in the source: the CLI prints the error alone.
#[error("pairing the publisher for the `{slot}` slot failed: {source}")]
pub(crate) struct SlotPairError {
    pub(crate) slot: &'static str,
    #[source]
    pub(crate) source: PairError,
}

/// Why a subscription's injections could not be prepared, reported as the cause itself.
// No `Error` impl: that leaves no blanket way to box it, so a caller always gets the cause.
#[derive(Debug)]
pub(crate) enum ResolveError {
    Pair(PairError),
    #[cfg(ruststream_alloc)]
    Slot(SlotPairError),
    #[cfg(ruststream_alloc)]
    NeedsHeaders(LayerNeedsHeadersError),
}

impl ResolveError {
    /// The failure as a registration of `subscription` reports it.
    pub(crate) fn startup_failure(self, subscription: &str) -> BoxError {
        match self {
            Self::Pair(err) => startup_failure("injections", subscription, err),
            #[cfg(ruststream_alloc)]
            Self::Slot(err) => startup_failure("injections", subscription, err),
            #[cfg(ruststream_alloc)]
            Self::NeedsHeaders(err) => startup_failure("injections", subscription, err),
        }
    }
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pair(err) => err.fmt(f),
            #[cfg(ruststream_alloc)]
            Self::Slot(err) => err.fmt(f),
            #[cfg(ruststream_alloc)]
            Self::NeedsHeaders(err) => err.fmt(f),
        }
    }
}

impl From<PairError> for ResolveError {
    fn from(err: PairError) -> Self {
        Self::Pair(err)
    }
}

#[cfg(ruststream_alloc)]
impl From<SlotPairError> for ResolveError {
    fn from(err: SlotPairError) -> Self {
        Self::Slot(err)
    }
}

#[cfg(ruststream_alloc)]
impl From<LayerNeedsHeadersError> for ResolveError {
    fn from(err: LayerNeedsHeadersError) -> Self {
        Self::NeedsHeaders(err)
    }
}

#[cfg(ruststream_alloc)]
impl From<ResolveError> for BoxError {
    fn from(err: ResolveError) -> Self {
        match err {
            ResolveError::Pair(err) => Self::from(err),
            ResolveError::Slot(err) => Self::from(err),
            ResolveError::NeedsHeaders(err) => Self::from(err),
        }
    }
}

/// A handler parameter resolved once per subscription at startup.
///
/// `Extra` is the include-site attachment for this element: a publish policy for [`Out`], any
/// placeholder for a parameter that needs nothing from the include site. The injection tuple
/// resolves element-by-element against a matching extra tuple, so
/// each slot pairs with its own attachment. The runtime resolves the whole
/// [`InjectDef::Injections`] tuple after the subscription opens and before the first delivery,
/// so injected values are live by construction.
pub(crate) trait FromStartup<B: Broker, Sub, Extra>: Sized {
    /// Resolves the injected value against the connected broker and the opened subscriber.
    ///
    /// Runs once per subscription, so the attachment arrives by value: a publish policy is
    /// consumed by its pairing, and no `Clone` is demanded of it.
    ///
    /// # Errors
    ///
    /// Returns [`ResolveError`] when the value cannot be prepared (a publish policy the broker
    /// refuses to pair) or cannot serve its publish path; startup then fails, exactly like a
    /// failing subscription.
    fn resolve(
        extra: Extra,
        connected: &Connected<B>,
        subscriber: &Sub,
        subscription: &str,
    ) -> impl Future<Output = Result<Self, ResolveError>>;
}

/// A definition with no injected parameters still resolves: to nothing.
impl<B: Broker, Sub: MaybeSync, Extra: MaybeSend> FromStartup<B, Sub, Extra> for () {
    fn resolve(
        _extra: Extra,
        _connected: &Connected<B>,
        _subscriber: &Sub,
        _subscription: &str,
    ) -> impl Future<Output = Result<Self, ResolveError>> {
        ready(Ok(()))
    }
}

/// Implements [`FromStartup`] for injection tuples: each element resolves in declaration
/// order, consuming its own extra (the two tuples are zipped positionally).
macro_rules! impl_from_startup_for_tuples {
    ($(($($name:ident: $extra:ident),+))+) => {$(
        impl<B, Sub, $($name, $extra),+> FromStartup<B, Sub, ($($extra,)+)> for ($($name,)+)
        where
            B: Broker,
            Sub: MaybeSync,
            $(
                $name: FromStartup<B, Sub, $extra> + MaybeSend,
                $extra: MaybeSend,
            )+
        {
            async fn resolve(
                extra: ($($extra,)+),
                connected: &Connected<B>,
                subscriber: &Sub,
                subscription: &str,
            ) -> Result<Self, ResolveError> {
                #[allow(non_snake_case)]
                let ($($extra,)+) = extra;
                Ok(($($name::resolve($extra, connected, subscriber, subscription).await?,)+))
            }
        }
    )+};
}

impl_from_startup_for_tuples! {
    (T1: E1)
    (T1: E1, T2: E2)
    (T1: E1, T2: E2, T3: E3)
    (T1: E1, T2: E2, T3: E3, T4: E4)
}

/// A subscriber definition whose handler takes startup-injected parameters.
///
/// Generated by `#[subscriber(..)]` when the signature carries [`Out`] parameters;
/// [`Self::Injections`] is their tuple, in declaration order.
pub trait InjectDef: MaybeSendSync {
    /// The input kind the handler consumes ([`Decoded<T>`](super::Decoded) for a typed `&T`
    /// parameter, [`RawBytes`](super::RawBytes) for a raw `&[u8]` one).
    type Input: InputKind;

    /// The broker's typed per-delivery context (see
    /// [`SubscriberDef::Context`](super::SubscriberDef::Context)).
    type Context;

    /// The subscription source this handler binds to.
    type Source;

    /// The tuple of startup-injected parameters ([`Out`], ...).
    type Injections;

    /// Builds the subscription source (fresh each call).
    fn source(&self) -> Self::Source;

    /// The concurrency policy for this subscriber's dispatch loop.
    fn workers(&self) -> Workers {
        Workers::sequential()
    }

    /// The failure policy for a handler panic and a decode failure.
    fn failure_policies(&self) -> FailurePolicies {
        FailurePolicies::default()
    }

    /// An optional human description (from the handler's doc comment), for `AsyncAPI`.
    fn description(&self) -> Option<&str> {
        None
    }

    /// The input type's serialized JSON Schema, when available.
    #[cfg(ruststream_alloc)]
    fn input_schema(&self) -> Option<String> {
        None
    }

    /// The serialized JSON Schema of the handler's typed header contract (its
    /// [`Headers<T>`](super::Headers) parameter), when available.
    #[cfg(ruststream_alloc)]
    fn headers_schema(&self) -> Option<String> {
        None
    }

    /// The messages this handler publishes, for the `AsyncAPI` `send` operations: every `Out`
    /// slot dictionary entry. The macro fills this in; the default declares nothing. Called
    /// once at registration.
    #[cfg(ruststream_alloc)]
    fn outgoing(&self) -> Vec<OutgoingMessageMetadata> {
        Vec::new()
    }

    /// The input type's [`Message`](crate::MessageInfo) name, when it implements that trait.
    fn message_name(&self) -> Option<&'static str> {
        None
    }

    /// The input type's [`Message`](crate::MessageInfo) description, when it implements that trait.
    fn message_description(&self) -> Option<&'static str> {
        None
    }
}

/// Runs an [`InjectDef`]'s handler body over an app state of type `S` (the same state-generic
/// shape as [`Handler`](super::Handler); see
/// [`PublishingCall`](super::PublishingCall) for the rationale).
pub(crate) trait InjectCall<S>: InjectDef {
    /// Runs the handler body with the resolved injections.
    fn call(
        &self,
        input: &<Self::Input as InputKind>::Target,
        injections: &Self::Injections,
        ctx: &mut Context<'_, Self::Context, S>,
    ) -> impl Future<Output = HandlerOutcome> + MaybeSend;
}

/// Builds the registration metadata for an injected definition mounted under `name`.
#[cfg(ruststream_alloc)]
pub(crate) fn inject_metadata<D: InjectDef>(name: &str, def: &D) -> HandlerMetadata {
    let mut meta = HandlerMetadata::raw(name.to_owned()).with_def_details(
        def.description(),
        def.input_schema(),
        def.headers_schema(),
        def.message_name(),
        def.message_description(),
    );
    meta.input_type = <D::Input as InputKind>::input_label();
    meta.deserialized = <D::Input as InputKind>::DESERIALIZED;
    meta.outgoing = def.outgoing();
    meta
}

/// The [`Handler`] built from an [`InjectDef`] once its injections resolved: decode, then run
/// the body with them.
#[doc(hidden)]
pub struct InjectHandler<Def: InjectDef, DecodeCodec> {
    pub(crate) def: Def,
    pub(crate) codec: DecodeCodec,
    pub(crate) injections: Def::Injections,
    pub(crate) decode: FailurePolicy,
}

impl<Def: InjectDef, DecodeCodec> fmt::Debug for InjectHandler<Def, DecodeCodec> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InjectHandler").finish_non_exhaustive()
    }
}

impl<Msg, Def, DecodeCodec, State> Handler<Msg, Def::Context, State>
    for InjectHandler<Def, DecodeCodec>
where
    Msg: Settle,
    Def: InjectCall<State>,
    Def::Input: Materialize<DecodeCodec, Msg>,
    Def::Context: MaybeSendSync,
    Def::Injections: MaybeSendSync,
    // See the same relaxation on `PublishingHandler`: `Materialize` carries whatever the input
    // needs of the codec, and a raw input needs nothing.
    DecodeCodec: MaybeSendSync,
    State: MaybeSendSync,
{
    async fn handle(
        &self,
        msg: &Msg,
        ctx: &mut Context<'_, Def::Context, State>,
    ) -> HandlerOutcome {
        if let Some(outcome) =
            refused::<Def::Input, DecodeCodec, Msg, Def::Context, State>(msg, self.decode, ctx)
        {
            return outcome;
        }
        // What the delivery materialized into lives on this stack frame and the handler borrows
        // its view, so the input path allocates nothing of its own (a raw input borrows the
        // payload, a carried one the delivery's own value).
        let held =
            match <Def::Input as Materialize<DecodeCodec, Msg>>::materialize(&self.codec, msg) {
                Ok(held) => held,
                Err(err) => {
                    return unmaterialized::<Def::Input, DecodeCodec, Msg, Def::Context, State>(
                        &err,
                        self.decode,
                        ctx,
                    );
                }
            };
        #[cfg(feature = "testing")]
        <Def::Input as Materialize<DecodeCodec, Msg>>::record(&held, ctx);
        let view = <Def::Input as Materialize<DecodeCodec, Msg>>::view(&held, msg);
        self.def.call(view, &self.injections, ctx).await
    }
}

#[cfg(test)]
#[cfg(ruststream_alloc)]
mod tests {
    use alloc::format;
    use core::future::ready;

    use super::{InjectCall, InjectDef, InjectHandler};
    use crate::Name;
    use crate::context::Context;
    use crate::dispatch::Workers;
    use crate::failure::{FailurePolicies, FailurePolicy};
    use crate::handler::HandlerOutcome;
    use crate::input::Decoded;

    /// A hand-written injected def overriding nothing optional, pinning the trait defaults that
    /// the macro always fills in.
    struct ManualInject;

    impl InjectDef for ManualInject {
        type Input = Decoded<u32>;
        type Context = ();
        type Source = Name;
        type Injections = ();

        fn source(&self) -> Name {
            Name::new("in")
        }
    }

    // Ignores the app state, so it is generic over it (mounts on any app).
    impl<S: Send + Sync> InjectCall<S> for ManualInject {
        fn call(
            &self,
            input: &u32,
            (): &(),
            _ctx: &mut Context<'_, (), S>,
        ) -> impl Future<Output = HandlerOutcome> {
            let _ = *input;
            ready(HandlerOutcome::ack())
        }
    }

    #[test]
    fn the_defaults_declare_nothing_the_macro_would_have_filled_in() {
        let def = ManualInject;
        assert_eq!(def.workers(), Workers::sequential());
        assert_eq!(def.failure_policies(), FailurePolicies::default());
        assert!(def.description().is_none());
        assert!(def.input_schema().is_none());
        assert!(def.headers_schema().is_none());
        assert!(def.outgoing().is_empty());
        assert!(def.message_name().is_none());
        assert!(def.message_description().is_none());
        assert!(format!("{:?}", def.source()).contains("in"));
    }

    /// The handler names itself and elides the definition, the codec and the resolved injections
    /// it carries.
    #[test]
    fn the_handler_renders_its_name_alone() {
        let handler = InjectHandler {
            def: ManualInject,
            codec: (),
            injections: (),
            decode: FailurePolicy::Drop,
        };
        assert_eq!(format!("{handler:?}"), "InjectHandler { .. }");
    }

    /// The decode diagnostic of the injected path. It is asserted on the handler itself because
    /// the subject is the warning's content, and a field value is only evaluated while a
    /// subscriber listens.
    #[cfg(feature = "json")]
    mod diagnostics {
        use super::ManualInject;
        use crate::HeaderSet;
        use crate::codec::JsonCodec;
        use crate::context::Context;
        use crate::dispatch::Delivery;
        use crate::failure::FailurePolicy;
        use crate::handler::Handler;
        use crate::inject::InjectHandler;
        use crate::testkit::delivery::one_delivery;
        use crate::testkit::log_capture::{find, start};
        use alloc::string::String;
        use ruststream::memory::MemoryBroker;

        /// The diagnostic names the subscription and the type that was expected, so the
        /// offending producer is findable from the logs; `fail_fast` still settles the message
        /// out of the way (the teardown is what makes the failure loud).
        #[tokio::test]
        async fn a_decode_failure_names_the_subscription_and_the_expected_type() {
            let broker = MemoryBroker::new();
            let msg = one_delivery(&broker, "in", b"not json").await;
            let handler = InjectHandler {
                def: ManualInject,
                codec: JsonCodec,
                injections: (),
                decode: FailurePolicy::FailFast,
            };

            let state = ();
            let delivery = Delivery::empty();
            let headers = HeaderSet::new();
            let mut ctx = Context::new("in", &headers, &state, (), &delivery);

            let (events, guard) = start();
            let settle = handler.handle(&msg, &mut ctx).await;
            drop(guard);

            let failure = find(&events, "codec decode failed");
            assert_eq!(failure.get("subscription").map(String::as_str), Some("in"));
            assert_eq!(failure.get("message_type").map(String::as_str), Some("u32"));
            assert!(
                failure
                    .get("error")
                    .is_some_and(|err| err.contains("decode")),
                "the diagnostic must carry the codec error: {failure:?}",
            );
            assert!(settle.is_drop());
        }
    }
}
