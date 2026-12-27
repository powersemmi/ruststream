//! [`Router`]: a broker-agnostic, statically-typed group of handler registrations.
//!
//! A `Router` collects subscriber registrations without a live broker, so a set of handlers can be
//! defined in its own module and mounted later. It is a consuming builder: each `include`/
//! `subscribe`/`handle` call takes the router by value and returns a new type carrying the added
//! registration, so the full registration list lives in the type. A builder function therefore
//! returns an opaque [`RouterDef`] rather than naming that type.
//!
//! Bind it to a broker by passing it to
//! [`BrokerScope::include_router`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html#method.include_router) inside
//! [`RustStream::with_broker`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.with_broker). Nothing connects or
//! subscribes until the application runs. Unlike a hand-rolled callback group, the app's global
//! [`layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.layer) stack DOES reach router handlers: each is wrapped
//! with the app's [`BlanketLayer`](crate::BlanketLayer) global when the router is mounted.

mod builder;
mod builders;
mod chain;
mod fold;
mod fold_batch;
mod fold_inject;
mod fold_plan;
mod fold_publish;
mod fold_retry;
mod form_eager;
mod form_out;
mod form_publish;
pub mod forms;
mod head;
mod include;
mod local;
mod local_out;
mod local_publish;
mod mount;
// The sink is the multi-thread runner's collector, whose closures own `Arc`s.
#[cfg(ruststream_alloc)]
mod mount_sink;
mod reply_room;
mod routes;
mod routes_inject;
mod routes_publish;

pub use builder::Router;
#[doc(hidden)]
pub use builder::{AttachDeclaration, AttachRetry, RouterBroker};
#[doc(hidden)]
pub use builders::RouterCommit;
pub use builders::{MapPublisher, RouterOut, RouterPublishing, RouterPublishingOut, RouterWith};
pub use chain::MountChain;
#[doc(hidden)]
pub use head::{ChainHead, Plain, Poison, PoisonAt, PoisonMode, Poisoned, SplitHead};
pub use local::LocalPipeline;
#[doc(hidden)]
pub use local::{BodyFits, LayerFits, PoolFits, RouterPipe, TakesPublishLayer, TakesWorkers};
// The typed default-reply token is machinery, but the macro expansion names it in generated
// types (the default attach of a sealed reply definition), so it is public and hidden.
#[doc(hidden)]
pub use fold::{
    Balance, OpenLayered, OpenRoutes, OpenedBatchRoute, OpenedRoute, RefusalRoom, RunRoutes,
    RunsBatches,
};
#[doc(hidden)]
pub use fold_batch::{
    OneTaskBatchDispatch, OneTaskBatchRoute, OpenBatchRoute, OpenedBatchDispatch,
    SequentialBatchPlan,
};
#[doc(hidden)]
pub use fold_plan::{
    BatchWidth, Dispatched, OneTaskDispatch, OneTaskPlanned, OneTaskRoute, OpenedDispatch,
    SequentialPlan, UnboundRetry,
};
#[doc(hidden)]
pub use fold_retry::{OneTaskRetriedRoute, OneTaskRouteSource};
#[doc(hidden)]
pub use mount::DefaultReply;
pub use mount::IncludeDef;
pub(crate) use mount::InputCodec;
#[doc(hidden)]
pub use mount::{
    BatchPublishInjectMount, BatchPublishMount, PublishInjectMount, PublishMount,
    RawReplyInjectMount, RawReplyMount, ReplyAttachment, RouterMount,
};
#[cfg(ruststream_alloc)]
#[doc(hidden)]
pub use mount_sink::{MountSink, Opened};
pub use reply_room::ReplyRoom;
#[cfg(ruststream_alloc)]
pub use routes::RouterDef;
#[cfg(ruststream_alloc)]
pub use routes::RouterHandlers;
#[doc(hidden)]
pub use routes::{
    AttemptsCounted, PublishesUnder, RetryDestinationsDeclared, RouteMetadata, RouteSubscription,
};

use crate::Connected;
use crate::batch::{BatchDef, CarriedBatch, DeserializedBatch, TypedBatch};
use crate::settings::BatchSized;
use crate::subscriber_def::SubscriberDef;
use crate::typed::Typed;

use routes::{BatchRoute, SubscribeRoute};
use routes_inject::{BatchInjectRoute, InjectRoute};
use routes_publish::{BatchPublishingRoute, PublishingRoute, RawReplyRoute};

#[cfg(ruststream_alloc)]
pub(crate) use crate::SourceBatch;
pub(crate) use crate::{LocalSourceMessage, SourceMessage};

/// The route a [`SubscriberDef`] `D` mounted on source `S` (decoded with `C`) becomes. Names the
/// otherwise unwieldy registration type.
pub(crate) type TypedRoute<B, S, D, C> = SubscribeRoute<
    S,
    Typed<LocalSourceMessage<B, S>, <D as SubscriberDef>::Input, C, <D as SubscriberDef>::Handler>,
    <D as SubscriberDef>::Context,
>;

/// The router that mounting a [`SubscriberDef`] `D` on source `S` (decoded with `C`) onto `R`
/// produces. `RC` / `RL` / `RP` are the router's own codec, layer and slot-pipeline parameters,
/// carried unchanged.
pub(crate) type IncludedRouter<B, S, D, C, RC, RL, RP, R> =
    Router<B, (TypedRoute<B, S, D, C>, R), RC, RL, RP>;

/// The route a [`BatchDef`] `D` mounted on source `S` (decoded with `C`) becomes.
pub(crate) type BatchTypedRoute<B, S, D, C> = BatchRoute<
    S,
    TypedBatch<SourceMessage<B, S>, <D as BatchDef>::Input, C, <D as BatchDef>::Handler>,
    <D as BatchDef>::Context,
    <D as BatchSized>::Size,
>;

/// The router that mounting a [`BatchDef`] `D` on source `S` (decoded with `C`) onto `R`
/// produces. See [`IncludedRouter`] for the carried parameters.
pub(crate) type IncludedBatchRouter<B, S, D, C, RC, RL, RP, R> =
    Router<B, (BatchTypedRoute<B, S, D, C>, R), RC, RL, RP>;

/// The route a self-deserializing [`BatchDef`] `D` mounted on source `S` becomes: no codec is
/// involved, so the adapter carries the message type, the element family `F` and the handler.
type DeserializedBatchRoute<B, S, D, F> = BatchRoute<
    S,
    DeserializedBatch<LocalSourceMessage<B, S>, F, <D as BatchDef>::Handler>,
    <D as BatchDef>::Context,
    <D as BatchSized>::Size,
>;

/// The router that mounting a self-deserializing [`BatchDef`] `D` on source `S` onto `R`
/// produces.
pub(crate) type IncludedRawBatchRouter<B, S, D, F, RC, RL, RP, R> =
    Router<B, (DeserializedBatchRoute<B, S, D, F>, R), RC, RL, RP>;

/// The route a carried [`BatchDef`] `D` mounted on source `S` becomes: the subscription's batches
/// lend their values of `T`, so the adapter carries the subscription and the value type.
type CarriedBatchRoute<B, S, D, T> = BatchRoute<
    S,
    CarriedBatch<S, Connected<B>, T, <D as BatchDef>::Handler>,
    <D as BatchDef>::Context,
    <D as BatchSized>::Size,
>;

/// The router that mounting a carried [`BatchDef`] `D` on source `S` onto `R` produces.
type IncludedCarriedBatchRouter<B, S, D, T, RC, RL, RP, R> =
    Router<B, (CarriedBatchRoute<B, S, D, T>, R), RC, RL, RP>;

/// The router that mounting an injected definition `D` on source `S` (decoded with `C`,
/// resolving its startup injections against the attachment `E`) onto `R` produces.
type InjectedRouter<B, S, D, C, E, RC, RL, RP, R> =
    Router<B, (InjectRoute<S, D, C, E>, R), RC, RL, RP>;

/// The batch counterpart of [`InjectedRouter`].
type BatchInjectedRouter<B, S, D, C, E, RC, RL, RP, R> =
    Router<B, (BatchInjectRoute<S, D, C, E, <D as BatchSized>::Size>, R), RC, RL, RP>;

/// The router that mounting a publishing [`PublishingDef`](crate::PublishingDef) `D` on
/// source `S` (decoded with `C`, replying through the policy `RP` and resolving its startup
/// injections against the attachment `E`) onto `R` produces. See [`IncludedRouter`] for the
/// carried parameters.
pub(crate) type PublishingRouter<B, S, D, C, Reply, E, RC, RL, RP, R> =
    Router<B, (PublishingRoute<S, D, C, Reply, E>, R), RC, RL, RP>;

/// The byte-reply counterpart of [`PublishingRouter`].
pub(crate) type RawReplyRouter<B, S, D, C, Reply, E, RC, RL, RP, R> =
    Router<B, (RawReplyRoute<S, D, C, Reply, E>, R), RC, RL, RP>;

/// The router that mounting a batch publishing
/// [`BatchPublishingDef`](crate::BatchPublishingDef) `D` on source `S` (decoded with `C`,
/// replying through the policy `Reply`) onto `R` produces.
type BatchPublishingRouter<B, S, D, C, Reply, E, RC, RL, RP, R> = Router<
    B,
    (
        BatchPublishingRoute<S, D, C, Reply, E, <D as BatchSized>::Size>,
        R,
    ),
    RC,
    RL,
    RP,
>;

/// The router that [`Router::merge`] produces: the merged router becomes one registration in the
/// list.
type MergedRouter<B, R2, C2, L2, P2, RC, RL, RP, R> =
    Router<B, (Router<B, R2, C2, L2, P2>, R), RC, RL, RP>;
