//! The deferred startup-injection routes: a handler whose `Out` parameters are only live once
//! the subscription is open.
//!
//! Like the publishing routes these store the pieces rather than a built handler: the injections
//! resolve right after the subscription opens and before the first delivery, so every injected
//! handle is live by construction and a "not ready" state is never representable inside the
//! handler.

#[cfg(ruststream_alloc)]
use alloc::sync::Arc;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
#[cfg(ruststream_alloc)]
use ruststream_core::{MaybeSend, MaybeSendSync};

#[cfg(ruststream_alloc)]
use crate::{BatchSubscriber, BuildBatchContext, BuildContext, Settle};
use crate::{Broker, Connected, SubscriptionSource};

#[cfg(ruststream_alloc)]
use crate::CopyPath;
use crate::Meta;
#[cfg(ruststream_alloc)]
use crate::batch::{BatchHandler, BatchLane, Injecting};
use crate::batch_inject::BatchInjectDef;
#[cfg(ruststream_alloc)]
use crate::batch_inject::BatchInjectHandler;
use crate::dispatch::Workers;
use crate::failure::FailurePolicies;
use crate::inject::InjectDef;
#[cfg(ruststream_alloc)]
use crate::inject::{FromStartup, InjectCall, InjectHandler};
#[cfg(ruststream_alloc)]
use crate::input::Materialize;
#[cfg(ruststream_alloc)]
use crate::lifecycle::BoxError;
#[cfg(ruststream_alloc)]
use crate::metadata::HandlerMetadata;
#[cfg(ruststream_alloc)]
use crate::middleware::BlanketLayer;
#[cfg(ruststream_alloc)]
use crate::publish::PublishPipeline;
#[cfg(ruststream_alloc)]
use crate::redelivery::open_subscription;
#[cfg(ruststream_alloc)]
use crate::redelivery::{CopyPathAddress, CopyPathPairing, RetrySetup, RetrySlot, ScopeDelivery};
use crate::retry::RetryOpen;

#[cfg(ruststream_alloc)]
use super::mount_sink::MountSink;
#[cfg(ruststream_alloc)]
use super::routes::MountRoute;
#[cfg(ruststream_alloc)]
use super::routes::RouteMeta;
use super::routes::{RouteMetadata, RouteSubscription, impl_copies_under, impl_plain_route};
#[cfg(ruststream_alloc)]
use super::{SourceBatch, SourceMessage};

/// One registration whose handler takes startup injections: an attached publish policy pairing
/// into an [`Out`](crate::Out) parameter. An implementation detail of
/// [`Router`](crate::Router)'s registration list.
///
/// `Extra` is the include-site attachment the injections resolve against, one element per
/// injected parameter.
#[doc(hidden)]
#[cfg_attr(
    not(ruststream_alloc),
    expect(
        dead_code,
        reason = "the one-task fold mounts this registration form in a later piece; the multi-thread mount reads it"
    )
)]
pub struct InjectRoute<Source, Def, DecodeCodec, Extra> {
    pub(super) source: Source,
    pub(super) def: Def,
    pub(super) codec: DecodeCodec,
    pub(super) extra: Extra,
    pub(super) meta: Meta,
    pub(super) policies: FailurePolicies,
    pub(super) workers: Workers,
}

/// The batch counterpart of [`InjectRoute`]. An implementation detail of
/// [`Router`](crate::Router)'s registration list.
#[doc(hidden)]
#[cfg_attr(
    not(ruststream_alloc),
    expect(
        dead_code,
        reason = "only the multi-thread mount reads the worker count of a batch registration"
    )
)]
pub struct BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size = ()> {
    pub(super) source: Source,
    pub(super) def: Def,
    pub(super) codec: DecodeCodec,
    pub(super) extra: Extra,
    pub(super) meta: Meta,
    pub(super) policies: FailurePolicies,
    pub(super) workers: Workers,
    /// The size the subscription opens its batches at, from the registration's `batch(n)`.
    pub(super) batch_size: NonZeroUsize,
    /// The size as a type: `BatchSize<N>` without `alloc`, `()` with it.
    pub(super) _size: PhantomData<fn() -> Size>,
}

/// See the publishing routes: a deferred route holds no built handler, so its `Debug` and its
/// metadata collection both go through the registration metadata.
macro_rules! debug_by_metadata {
    ($($route:ident<$($param:ident),+>),+ $(,)?) => {$(
        impl<$($param),+> fmt::Debug for $route<$($param),+> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($route))
                    .field("meta", &self.meta)
                    .finish_non_exhaustive()
            }
        }

        #[cfg(ruststream_alloc)]
        impl<$($param),+> RouteMeta for $route<$($param),+> {
            fn collect(&self, out: &mut Vec<HandlerMetadata>) {
                out.push(self.meta.clone());
            }
        }
    )+};
}

debug_by_metadata!(
    InjectRoute<Source, Def, DecodeCodec, Extra>,
    BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>,
);

/// Implements the three per-route marker impls the mount chain reads: the retry position is
/// unbound, the metadata is reachable, and the descriptor's copy path is the route's.
macro_rules! impl_route_markers {
    ($($route:ident<$($param:ident),+>),+ $(,)?) => {$(
        impl<$($param),+> RetryOpen for $route<$($param),+> {}

        impl<$($param),+> RouteMetadata for $route<$($param),+> {
            fn metadata_mut(&mut self) -> &mut Meta {
                &mut self.meta
            }
        }

    )+};
}

impl_route_markers!(
    InjectRoute<Source, Def, DecodeCodec, Extra>,
    BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>,
);

impl_plain_route!(
    [Source, Def, DecodeCodec, Extra] InjectRoute<Source, Def, DecodeCodec, Extra>,
    [Source, Def, DecodeCodec, Extra, Size]
        BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>,
);

impl_copies_under!(
    [Source, Def, DecodeCodec, Extra] InjectRoute<Source, Def, DecodeCodec, Extra>,
    [Source, Def, DecodeCodec, Extra, Size]
        BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>,
);

impl<B, Source, Def, DecodeCodec, Extra> RouteSubscription<B>
    for InjectRoute<Source, Def, DecodeCodec, Extra>
where
    B: Broker,
    Source: SubscriptionSource<Connected<B>>,
    Def: InjectDef,
{
    type Source = Source;
    type Copies = <Source as SubscriptionSource<Connected<B>>>::Copies;
    type Context = Def::Context;

    fn descriptor(&self) -> &Source {
        &self.source
    }
}

impl<B, Source, Def, DecodeCodec, Extra, Size> RouteSubscription<B>
    for BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>
where
    B: Broker,
    Source: SubscriptionSource<Connected<B>>,
    Def: BatchInjectDef,
{
    type Source = Source;
    type Copies = <Source as SubscriptionSource<Connected<B>>>::Copies;
    type Context = Def::Context;

    fn descriptor(&self) -> &Source {
        &self.source
    }
}

#[cfg(ruststream_alloc)]
impl<B, Source, Def, DecodeCodec, Extra, State> MountRoute<B, State>
    for InjectRoute<Source, Def, DecodeCodec, Extra>
where
    B: Broker + 'static,
    Source: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    <Source::Copies as CopyPath>::Path:
        CopyPathPairing<B, Def::Context> + CopyPathAddress<Connected<B>, Source>,
    Source::Subscriber: MaybeSendSync + 'static,
    SourceMessage<B, Source>: Settle + 'static,
    State: MaybeSendSync + 'static,
    Def: InjectCall<State> + 'static,
    Def::Input: Materialize<DecodeCodec, SourceMessage<B, Source>>,
    Def::Injections: FromStartup<B, Source::Subscriber, Extra> + MaybeSendSync + 'static,
    Def::Context: BuildContext<SourceMessage<B, Source>> + MaybeSendSync + 'static,
    // Not `Codec`: `Materialize` already carries what the input asks of it, and a byte input
    // asks for nothing - its route is built with `()` there.
    DecodeCodec: MaybeSendSync + 'static,
    Extra: MaybeSendSync + 'static,
{
    type Context = Def::Context;
    type Copies = <Source::Copies as CopyPath>::Path;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Def::Context, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
        Slot: RetrySlot<B, Def::Context, <Source::Copies as CopyPath>::Path>,
    {
        let Self {
            source,
            def,
            codec,
            extra,
            mut meta,
            policies,
            workers,
        } = self;
        // The handler only exists once the injections resolve, and the wrapped handler's type
        // borrows the layer it was applied through, so the runner applies `global` where it
        // spawns the loop.
        let global = global.clone();
        let setup = setup.resolve::<<Source::Copies as CopyPath>::Path>(&mut meta);
        let copies = pipeline.clone();
        sink.push_workers(
            meta,
            policies,
            workers,
            global,
            async move |connected: Arc<Connected<B>>, scope: Arc<ScopeDelivery>, name: Arc<str>| {
                let (subscriber, delivery, retry) = open_subscription::<B, _, Def::Context, _, _>(
                    source,
                    connected.as_ref(),
                    &scope,
                    &name,
                    setup,
                    copies,
                )
                .await?;
                let injections =
                    Def::Injections::resolve(extra, connected.as_ref(), &subscriber, &name)
                        .await
                        .map_err(BoxError::from)?;
                let handler = InjectHandler {
                    def,
                    codec,
                    injections,
                    decode: policies.decode,
                };
                Ok((subscriber, handler, delivery, retry))
            },
        );
    }
}

#[cfg(ruststream_alloc)]
impl<B, Source, Def, DecodeCodec, Extra, Size, State> MountRoute<B, State>
    for BatchInjectRoute<Source, Def, DecodeCodec, Extra, Size>
where
    B: Broker + 'static,
    Source: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    <Source::Copies as CopyPath>::Path:
        CopyPathPairing<B, Def::Context> + CopyPathAddress<Connected<B>, Source>,
    Source::Subscriber: BatchSubscriber + MaybeSendSync + 'static,
    SourceMessage<B, Source>: Settle + 'static,
    State: MaybeSendSync + 'static,
    Def: BatchInjectDef + 'static,
    Def::Input: BatchLane<DecodeCodec>,
    Def::Injections: FromStartup<B, Source::Subscriber, Extra> + MaybeSendSync + 'static,
    Def::Context: BuildBatchContext<SourceMessage<B, Source>> + MaybeSendSync + 'static,
    Injecting<Def, DecodeCodec, SourceMessage<B, Source>>:
        BatchHandler<SourceBatch<B, Source>, Def::Context, State> + 'static,
    DecodeCodec: MaybeSendSync + 'static,
    Extra: MaybeSendSync + 'static,
{
    type Context = Def::Context;
    type Copies = <Source::Copies as CopyPath>::Path;

    fn mount_one<G, PP, Sink, Slot>(
        self,
        _global: &G,
        pipeline: &PP,
        sink: &mut Sink,
        setup: RetrySetup<B, Def::Context, Slot>,
    ) where
        G: BlanketLayer + Clone + MaybeSendSync + 'static,
        PP: PublishPipeline + Clone + MaybeSend + 'static,
        Sink: MountSink<B, State>,
        Slot: RetrySlot<B, Def::Context, <Source::Copies as CopyPath>::Path>,
    {
        // Per-message layers cannot wrap a whole-batch handler, so no layer applies here.
        let Self {
            source,
            def,
            codec,
            extra,
            mut meta,
            policies,
            workers,
            batch_size,
            ..
        } = self;
        let setup = setup.resolve::<<Source::Copies as CopyPath>::Path>(&mut meta);
        let copies = pipeline.clone();
        sink.push_batch::<_, _, _, _, Def::Context, _>(
            meta,
            policies,
            workers,
            batch_size,
            async move |connected: Arc<Connected<B>>, scope: Arc<ScopeDelivery>, name: Arc<str>| {
                let (subscriber, delivery, retry) = open_subscription::<B, _, Def::Context, _, _>(
                    source,
                    connected.as_ref(),
                    &scope,
                    &name,
                    setup,
                    copies,
                )
                .await?;
                let injections =
                    Def::Injections::resolve(extra, connected.as_ref(), &subscriber, &name)
                        .await
                        .map_err(BoxError::from)?;
                let handler = <Def::Input as BatchLane<DecodeCodec>>::injecting::<
                    Def,
                    SourceMessage<B, Source>,
                >(BatchInjectHandler {
                    def,
                    codec,
                    injections,
                    decode: policies.decode,
                });
                Ok((subscriber, handler, delivery, retry))
            },
        );
    }
}

#[cfg(all(test, feature = "json"))]
mod tests {
    use super::*;
    use crate::Name;
    use crate::codec::JsonCodec;
    use alloc::format;

    /// The injection routes hold no built handler to print, so their `Debug` has to identify the
    /// registration by its metadata; without that a router's registration list is anonymous.
    #[test]
    fn an_injection_route_debug_names_the_registration() {
        let single = InjectRoute {
            source: Name::new("jobs"),
            def: (),
            codec: JsonCodec,
            extra: ((),),
            meta: Meta::raw("jobs"),
            policies: FailurePolicies::default(),
            workers: Workers::sequential(),
        };
        let rendered = format!("{single:?}");
        assert!(rendered.contains("InjectRoute"), "{rendered}");
        assert!(rendered.contains("jobs"), "{rendered}");

        let batched: BatchInjectRoute<_, _, _, _, ()> = BatchInjectRoute {
            source: Name::new("bulk-jobs"),
            def: (),
            codec: JsonCodec,
            extra: ((),),
            meta: Meta::raw("bulk-jobs"),
            policies: FailurePolicies::default(),
            workers: Workers::sequential(),
            batch_size: crate::nonzero!(8),
            _size: PhantomData,
        };
        let rendered = format!("{batched:?}");
        assert!(rendered.contains("BatchInjectRoute"), "{rendered}");
        assert!(rendered.contains("bulk-jobs"), "{rendered}");
    }
}
