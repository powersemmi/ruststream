//! Router mounts for the reply-publishing forms and the commits their chains resolve through.
//!
//! Each form hands back a [`RouterWith`] chain: `.out(Reply, policy)` names the reply's publish
//! policy and the steps after it fill the rest of the wiring, and the terminal `.build()` adds
//! the registration - with the broker's own [`DefaultPublish`](crate::DefaultPublish) policy when
//! nothing was named. The subscription source comes from the definition, so the attachment only
//! ever carries the publish side.

// The typed default reply needs a default codec to encode with, so those pieces are gated the
// same way; the byte-reply default publishes bare bytes and needs only `DefaultPublish`.
use crate::{BatchSubscriber, Broker, Connected, DefaultPublish, SubscriptionSource};
use ruststream_core::MaybeSend;

use crate::batch::BatchLane;
use crate::batch_publishing::BatchPublishingDef;
use crate::input::Materialize;
#[cfg(any(feature = "json", feature = "cbor", feature = "msgpack"))]
use crate::publish::ReplyWiring;
use crate::publish::{PublishPipeline, RawReplyWiring};
use crate::publishing::PublishingDef;
use crate::settings::{BatchSized, DefMountCodec, MountsWith};
use crate::slot::{IntoSlotSource, WithSource};
use crate::{SourceMessage, SourceSubscriber};

use super::builder::Router;
use super::builders::{RouterCommit, RouterPublishing, RouterWith};
use super::mount::{BatchPublishMount, DefaultReply, PublishMount, RawReplyMount, RouterMount};
use super::{BatchPublishingRouter, PublishingRouter, RawReplyRouter, forms};

/// What a reply definition's single-delivery input decodes with when it mounts on a router of
/// broker `B` with the surface codec `RouteCodec`.
type ReplyDecoder<Def, B, RouteCodec> =
    DefMountCodec<Def, <Def as PublishingDef>::Input, RouteCodec, Connected<B>>;

/// The same for a batch reply definition's element.
type BatchReplyDecoder<Def, B, RouteCodec> =
    DefMountCodec<Def, <Def as BatchPublishingDef>::Input, RouteCodec, Connected<B>>;

// The three chain-producing entry points.

/// Implements [`RouterMount`] for a reply-only form: the chain starts with the reply position on
/// the broker's default and no slots beside it.
macro_rules! reply_form {
    ($($form:ty => $mount:ty),+ $(,)?) => {$(
        impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def>
            RouterMount<Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def> for $form
        where
            B: Broker + 'static,
            RoutePipe: PublishPipeline,
        {
            type Out = RouterPublishing<
                $mount,
                Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
                Def,
            >;

            fn begin(
                def: Def,
                router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
            ) -> Self::Out {
                RouterWith::new(def, (DefaultReply, ()), router)
            }
        }
    )+};
}

reply_form! {
    forms::Publishing => PublishMount,
    forms::RawReply => RawReplyMount,
    forms::BatchPublishing => BatchPublishMount,
}

// The commits. A named policy is wrapped in `WithSource`: the default marker and the
// policy-driven commit must live on different type constructors to keep the impls disjoint.

impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def, Policy>
    RouterCommit<PublishMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>
    for (WithSource<Policy>, ())
where
    B: Broker + 'static,
    RoutePipe: PublishPipeline,
    // Resolved against the input kind: a byte input decodes with `()`, so a byte-in route
    // carries no demand for a default codec the build may not have.
    Def: PublishingDef
        + MountsWith<<Def as PublishingDef>::Input, RouteCodec, Connected<B>>
        + 'static,
    Def::Source: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    SourceSubscriber<B, Def::Source>: MaybeSend + 'static,
    Def::Input: Materialize<ReplyDecoder<Def, B, RouteCodec>, SourceMessage<B, Def::Source>>,
    Policy: 'static,
{
    type Out = PublishingRouter<
        B,
        Def::Source,
        Def,
        ReplyDecoder<Def, B, RouteCodec>,
        Policy,
        ((),),
        RouteCodec,
        RouteLayers,
        RoutePipe,
        Routes,
    >;

    fn commit(
        self,
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
    ) -> Self::Out {
        let codec = def.mounted_codec(&router.codec);
        let source = def.source();
        // No slot attachment on this form, so the injections resolve against the unit padding.
        router.mount_publishing_source(source, def, codec, self.0.into_source(), ((),))
    }
}

#[cfg(any(feature = "json", feature = "cbor", feature = "msgpack"))]
impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def>
    RouterCommit<PublishMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>
    for (DefaultReply, ())
where
    B: Broker + 'static,
    RoutePipe: PublishPipeline,
    B::Connected: DefaultPublish,
    (
        WithSource<ReplyWiring<<B::Connected as DefaultPublish>::Policy>>,
        (),
    ): RouterCommit<PublishMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>,
{
    type Out = <(
        WithSource<ReplyWiring<<B::Connected as DefaultPublish>::Policy>>,
        (),
    ) as RouterCommit<
        PublishMount,
        Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
        Def,
    >>::Out;

    fn commit(
        self,
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
    ) -> Self::Out {
        // The typed default reply: the broker's plain publish policy under the default codec,
        // committed as if `.out(Reply, <policy>)` had been chained.
        (
            WithSource::new(ReplyWiring::new(
                <B::Connected as DefaultPublish>::Policy::default(),
            )),
            (),
        )
            .commit(def, router)
    }
}

impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def, Policy>
    RouterCommit<RawReplyMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>
    for (WithSource<Policy>, ())
where
    B: Broker + 'static,
    RoutePipe: PublishPipeline,
    // Resolved against the input kind: a byte input decodes with `()`, so a byte-in route
    // carries no demand for a default codec the build may not have.
    Def: PublishingDef
        + MountsWith<<Def as PublishingDef>::Input, RouteCodec, Connected<B>>
        + 'static,
    Def::Source: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    SourceSubscriber<B, Def::Source>: MaybeSend + 'static,
    Def::Input: Materialize<ReplyDecoder<Def, B, RouteCodec>, SourceMessage<B, Def::Source>>,
    Policy: 'static,
{
    type Out = RawReplyRouter<
        B,
        Def::Source,
        Def,
        ReplyDecoder<Def, B, RouteCodec>,
        Policy,
        ((),),
        RouteCodec,
        RouteLayers,
        RoutePipe,
        Routes,
    >;

    fn commit(
        self,
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
    ) -> Self::Out {
        let codec = def.mounted_codec(&router.codec);
        let source = def.source();
        router.mount_raw_reply_source(source, def, codec, self.0.into_source(), ((),))
    }
}

// The serialized wire's default: the broker's plain publish policy taken bare - no codec is
// demanded, so this commit exists in a build with no codec feature at all.
impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def>
    RouterCommit<RawReplyMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>
    for (DefaultReply, ())
where
    B: Broker + 'static,
    RoutePipe: PublishPipeline,
    B::Connected: DefaultPublish,
    (
        WithSource<RawReplyWiring<<B::Connected as DefaultPublish>::Policy>>,
        (),
    ): RouterCommit<RawReplyMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>,
{
    type Out = <(
        WithSource<RawReplyWiring<<B::Connected as DefaultPublish>::Policy>>,
        (),
    ) as RouterCommit<
        RawReplyMount,
        Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
        Def,
    >>::Out;

    fn commit(
        self,
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
    ) -> Self::Out {
        (
            WithSource::new(RawReplyWiring::new(
                <B::Connected as DefaultPublish>::Policy::default(),
            )),
            (),
        )
            .commit(def, router)
    }
}

impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def, Policy>
    RouterCommit<BatchPublishMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>
    for (WithSource<Policy>, ())
where
    B: Broker + 'static,
    // As on the single-message routes: the input kind decides whether a codec is wanted here.
    Def: BatchPublishingDef
        + BatchSized
        + MountsWith<<Def as BatchPublishingDef>::Input, RouteCodec, Connected<B>>
        + 'static,
    Def::Source: SubscriptionSource<Connected<B>> + MaybeSend + 'static,
    SourceSubscriber<B, Def::Source>: BatchSubscriber + MaybeSend + 'static,
    Def::Input: BatchLane<BatchReplyDecoder<Def, B, RouteCodec>>,
    Policy: 'static,
{
    type Out = BatchPublishingRouter<
        B,
        Def::Source,
        Def,
        BatchReplyDecoder<Def, B, RouteCodec>,
        Policy,
        ((),),
        RouteCodec,
        RouteLayers,
        RoutePipe,
        Routes,
    >;

    fn commit(
        self,
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
    ) -> Self::Out {
        let codec = def.mounted_codec(&router.codec);
        let source = def.source();
        router.mount_batch_publishing_source(source, def, codec, self.0.into_source(), ((),))
    }
}

#[cfg(any(feature = "json", feature = "cbor", feature = "msgpack"))]
impl<B, Routes, RouteCodec, RouteLayers, RoutePipe, Def>
    RouterCommit<BatchPublishMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>
    for (DefaultReply, ())
where
    B: Broker + 'static,
    B::Connected: DefaultPublish,
    (
        WithSource<ReplyWiring<<B::Connected as DefaultPublish>::Policy>>,
        (),
    ): RouterCommit<BatchPublishMount, Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>, Def>,
{
    type Out = <(
        WithSource<ReplyWiring<<B::Connected as DefaultPublish>::Policy>>,
        (),
    ) as RouterCommit<
        BatchPublishMount,
        Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
        Def,
    >>::Out;

    fn commit(
        self,
        def: Def,
        router: Router<B, Routes, RouteCodec, RouteLayers, RoutePipe>,
    ) -> Self::Out {
        (
            WithSource::new(ReplyWiring::new(
                <B::Connected as DefaultPublish>::Policy::default(),
            )),
            (),
        )
            .commit(def, router)
    }
}
