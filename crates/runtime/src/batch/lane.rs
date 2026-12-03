//! The dispatch adapter each batch element lane mounts a body through once its startup
//! injections resolved, or once its reply publisher paired.
//!
//! The codec lanes decode every element into the loop's reusable vector, so their bodies run
//! inside [`BatchInjectHandler`] and [`BatchPublishingHandler`]. The self-deserializing lane
//! constructs each element over its delivery's payload ([`DeserializedBatch`]), and the carried
//! lane lends the slice its batch holds ([`CarriedBatch`]): those bodies run inside the adapter
//! their plain form already uses, wrapped with what resolved at startup. Per element they cost
//! what the plain form costs; the injections are lent by reference.

use core::fmt;
use core::future::ready;
use core::marker::PhantomData;
use ruststream_core::{BatchSlot, MaybeSend, MaybeSendSync};
use serde::Serialize;

#[cfg(ruststream_alloc)]
use crate::metadata::HandlerMetadata;
use crate::publish::{PublishPipeline, ReplyPublisher};
#[cfg(feature = "testing")]
use crate::testing::coordinator::Origin;
use crate::{BuildBatchContext, Settle};

use super::super::batch_inject::{BatchInjectCall, BatchInjectDef, BatchInjectHandler};
use super::super::batch_publishing::{
    BatchPublishingCall, BatchPublishingDef, BatchPublishingHandler, ReplyLoss, answer_batch,
};
use super::super::context::Context;
use super::super::handle::Deserialized;
use super::super::input::{Carried, DecodeWith, Decoded, DecodedPair, InputKind, Lend, Provided};
use super::{
    BatchHandler, BatchResult, CarriedBatch, DeserializedBatch, SliceHandler, SourceCarriesBatch,
};

/// What a batch adapter keeps for the body it runs until the batch is settled: nothing for a
/// body that only settles, and the replies a refused publish lost for one that answers, on the
/// build without `alloc` (with it, those ride the outcome as a continuation).
pub(crate) trait SettleRoom {
    /// What one batch keeps.
    type Held: MaybeSend;

    /// The room of a batch with nothing kept.
    fn held() -> Self::Held;

    /// Runs what the batch kept, once it is settled.
    fn after(held: &mut Self::Held) -> impl Future<Output = ()> + MaybeSend;
}

impl SettleRoom for () {
    type Held = ();

    fn held() {}

    fn after((): &mut ()) -> impl Future<Output = ()> + MaybeSend {
        ready(())
    }
}

/// The room of a body that answers, sized by the mount's batch size `Size`. Machinery; never
/// named directly.
#[doc(hidden)]
pub struct Answers<Size>(PhantomData<fn() -> Size>);

impl<Size> fmt::Debug for Answers<Size> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answers").finish_non_exhaustive()
    }
}

impl<Size: ReplyLoss> SettleRoom for Answers<Size> {
    type Held = Size::Held;

    fn held() -> Size::Held {
        Size::held()
    }

    fn after(held: &mut Size::Held) -> impl Future<Output = ()> + MaybeSend {
        Size::react(held)
    }
}

/// One batch's run of the body `Inner` inside a lane's adapter, with what the room keeps for it
/// until the batch is settled. Keyed by the room, so a body that only settles and one that
/// answers each have their own run.
pub(crate) trait RoomStep<Inner, T, C, S>: SettleRoom {
    /// Runs `inner` on one batch and returns the settlement it asks for.
    fn step<'run>(
        inner: &'run Inner,
        batch: &'run [T],
        held: &'run mut Self::Held,
        ctx: &'run mut Context<'_, C, S>,
    ) -> impl Future<Output = BatchResult> + MaybeSend + 'run;
}

// A body that only settles keeps nothing past its run.
impl<Inner, T, C, S> RoomStep<Inner, T, C, S> for ()
where
    Inner: SliceHandler<T, C, S>,
{
    #[inline]
    fn step<'run>(
        inner: &'run Inner,
        batch: &'run [T],
        (): &'run mut (),
        ctx: &'run mut Context<'_, C, S>,
    ) -> impl Future<Output = BatchResult> + MaybeSend + 'run {
        inner.handle_slice(batch, ctx)
    }
}

/// A body with startup injections, together with what resolved for them: what the
/// self-deserializing and carried adapters run, in the room [`Injects`]. Machinery; never named directly.
#[doc(hidden)]
pub struct Injected<Def: BatchInjectDef> {
    def: Def,
    injections: Def::Injections,
}

impl<Def: BatchInjectDef> fmt::Debug for Injected<Def> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Injected").finish_non_exhaustive()
    }
}

/// The room of a body with startup injections: it keeps nothing past its run. Machinery; never
/// named directly.
#[doc(hidden)]
pub struct Injects;

impl fmt::Debug for Injects {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Injects").finish_non_exhaustive()
    }
}

impl SettleRoom for Injects {
    type Held = ();

    fn held() {}

    fn after((): &mut ()) -> impl Future<Output = ()> + MaybeSend {
        ready(())
    }
}

impl<T, Def, C, S> RoomStep<Injected<Def>, T, C, S> for Injects
where
    Def: BatchInjectDef<Context = C> + BatchInjectCall<S, T>,
    Def::Injections: MaybeSendSync,
{
    #[inline]
    fn step<'run>(
        inner: &'run Injected<Def>,
        batch: &'run [T],
        (): &'run mut (),
        ctx: &'run mut Context<'_, C, S>,
    ) -> impl Future<Output = BatchResult> + MaybeSend + 'run {
        inner.def.call(batch, &inner.injections, ctx)
    }
}

/// A body that answers, together with the reply publisher it paired at startup and its resolved
/// injections: the step the self-deserializing and carried adapters run, publishing the replies
/// as [`BatchPublishingHandler`] does. Machinery; never named directly.
#[doc(hidden)]
pub struct Answered<Def: BatchPublishingDef, Publisher, Pipeline, Size> {
    def: Def,
    publisher: Publisher,
    pipeline: Pipeline,
    injections: Def::Injections,
    #[cfg(feature = "testing")]
    origin: Origin,
    size: PhantomData<fn() -> Size>,
}

impl<Def: BatchPublishingDef, Publisher, Pipeline, Size> fmt::Debug
    for Answered<Def, Publisher, Pipeline, Size>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answered").finish_non_exhaustive()
    }
}

impl<T, Def, C, S, Publisher, Pipeline, Size>
    RoomStep<Answered<Def, Publisher, Pipeline, Size>, T, C, S> for Answers<Size>
where
    Def: BatchPublishingDef<Context = C> + BatchPublishingCall<S, T>,
    Def::Injections: MaybeSendSync,
    Def::Reply: Serialize + MaybeSendSync,
    Publisher: ReplyPublisher<C>,
    Pipeline: PublishPipeline,
    Size: ReplyLoss,
    T: MaybeSendSync,
    C: MaybeSendSync,
    S: MaybeSendSync,
{
    async fn step<'run>(
        inner: &'run Answered<Def, Publisher, Pipeline, Size>,
        batch: &'run [T],
        lost: &'run mut Size::Held,
        ctx: &'run mut Context<'_, C, S>,
    ) -> BatchResult {
        match inner.def.call(batch, &inner.injections, ctx).await {
            Ok(replies) => {
                answer_batch::<_, _, _, Size, _, _>(
                    &inner.publisher,
                    &inner.pipeline,
                    inner.def.reply_name(),
                    &replies,
                    lost,
                    ctx,
                    #[cfg(feature = "testing")]
                    inner.origin,
                )
                .await
            }
            Err(result) => result,
        }
    }
}

/// How one batch element lane runs a body with startup injections: the adapter it mounts the
/// body through, built from the handler a codec lane runs as it is. `DecodeCodec` is what the
/// mount resolved the lane's input with (the carried lane's names the subscription its values
/// are lent by). Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be decoded with the codec `{DecodeCodec}`",
    note = "a typed input derives `serde::Deserialize` or `InMessages`; a `Deserialized` input \
            decodes with any codec (it never calls one); a carried input is lent by the \
            subscription it mounts on"
)]
pub trait BatchLane<DecodeCodec>: InputKind {
    /// The adapter that runs a body with startup injections on this lane, over deliveries of
    /// the message type `M`.
    type Injecting<Def: BatchInjectDef, M>;

    /// Mounts the body `handler` holds, with its resolved injections, on this lane.
    fn injecting<Def: BatchInjectDef, M>(
        handler: BatchInjectHandler<Def, DecodeCodec>,
    ) -> Self::Injecting<Def, M>;

    /// Records in `meta` what the lane decodes its elements with.
    #[cfg(ruststream_alloc)]
    #[must_use]
    fn described(meta: HandlerMetadata) -> HandlerMetadata;
}

/// How one batch element lane runs `Def`'s body that answers, on a subscription whose batches
/// are `Batch`, under the app state `State`, through whatever publish pipeline the app mounts:
/// the adapter the lane mounts it through, built from the handler a codec lane runs as it is.
/// Machinery; never named directly.
#[doc(hidden)]
pub trait AnswersBatches<Def, DecodeCodec, Publisher, Size, Batch, State>:
    BatchLane<DecodeCodec>
where
    Def: BatchPublishingDef,
{
    /// The adapter, for the publish pipeline `Pipeline` the replies go through.
    type Answering<Pipeline: PublishPipeline + 'static>: BatchHandler<Batch, Def::Context, State>
        + 'static;

    /// Mounts the body `handler` holds, with its paired reply publisher, on this lane.
    fn answering<Pipeline: PublishPipeline + 'static>(
        handler: BatchPublishingHandler<Def, DecodeCodec, Publisher, Pipeline, Size>,
    ) -> Self::Answering<Pipeline>;
}

/// Implements [`BatchLane`] and [`AnswersBatches`] for a codec lane: the handler runs as it is.
macro_rules! codec_lane {
    ($([$($param:ident),*] $kind:ty),+ $(,)?) => {$(
        impl<DecodeCodec, $($param),*> BatchLane<DecodeCodec> for $kind
        where
            $kind: DecodeWith<DecodeCodec>,
        {
            type Injecting<Def: BatchInjectDef, M> = BatchInjectHandler<Def, DecodeCodec>;

            #[inline]
            fn injecting<Def: BatchInjectDef, M>(
                handler: BatchInjectHandler<Def, DecodeCodec>,
            ) -> BatchInjectHandler<Def, DecodeCodec> {
                handler
            }

            #[cfg(ruststream_alloc)]
            fn described(meta: HandlerMetadata) -> HandlerMetadata {
                meta.decoded_with::<Self, DecodeCodec>()
            }
        }

        impl<DecodeCodec, Def, Publisher, Size, Batch, M, State, $($param),*>
            AnswersBatches<Def, DecodeCodec, Publisher, Size, Batch, State> for $kind
        where
            $kind: DecodeWith<DecodeCodec>,
            Batch: BatchSlot<Message = M>,
            M: Settle,
            Def: BatchPublishingDef<Input = $kind> + BatchPublishingCall<State> + 'static,
            Def::Injections: MaybeSendSync + 'static,
            Def::Reply: Serialize + MaybeSendSync,
            Def::Context: BuildBatchContext<M> + MaybeSendSync + 'static,
            DecodeCodec: MaybeSendSync + 'static,
            Publisher: ReplyPublisher<Def::Context> + 'static,
            Size: ReplyLoss + 'static,
            State: MaybeSendSync,
        {
            type Answering<Pipeline: PublishPipeline + 'static> =
                BatchPublishingHandler<Def, DecodeCodec, Publisher, Pipeline, Size>;

            #[inline]
            fn answering<Pipeline: PublishPipeline + 'static>(
                handler: BatchPublishingHandler<Def, DecodeCodec, Publisher, Pipeline, Size>,
            ) -> Self::Answering<Pipeline> {
                handler
            }
        }
    )+};
}

codec_lane!([T] Decoded<T>, [H, P] DecodedPair<H, P>);

/// The body of an answering mount without its codec, which the lanes below never call.
fn answered<Def, DecodeCodec, Publisher, Pipeline, Size>(
    handler: BatchPublishingHandler<Def, DecodeCodec, Publisher, Pipeline, Size>,
) -> Answered<Def, Publisher, Pipeline, Size>
where
    Def: BatchPublishingDef,
{
    Answered {
        def: handler.def,
        publisher: handler.publisher,
        pipeline: handler.pipeline,
        injections: handler.injections,
        #[cfg(feature = "testing")]
        origin: handler.origin,
        size: PhantomData,
    }
}

impl<DecodeCodec, F> BatchLane<DecodeCodec> for Provided<F>
where
    F: MaybeSendSync + 'static,
{
    type Injecting<Def: BatchInjectDef, M> = DeserializedBatch<M, F, Injected<Def>, Injects>;

    fn injecting<Def: BatchInjectDef, M>(
        handler: BatchInjectHandler<Def, DecodeCodec>,
    ) -> Self::Injecting<Def, M> {
        let decode = handler.decode;
        DeserializedBatch::over(Injected {
            def: handler.def,
            injections: handler.injections,
        })
        .with_decode(decode)
    }

    #[cfg(ruststream_alloc)]
    fn described(meta: HandlerMetadata) -> HandlerMetadata {
        meta.decoded_with::<Self, DecodeCodec>()
    }
}

impl<DecodeCodec, F, Def, Publisher, Size, Batch, M, State>
    AnswersBatches<Def, DecodeCodec, Publisher, Size, Batch, State> for Provided<F>
where
    F: Deserialized + MaybeSendSync + 'static,
    Batch: BatchSlot<Message = M>,
    M: Settle + 'static,
    Def: BatchPublishingDef + for<'p> BatchPublishingCall<State, F::Output<'p>> + 'static,
    Def::Injections: MaybeSendSync + 'static,
    Def::Reply: Serialize + MaybeSendSync,
    Def::Context: BuildBatchContext<M> + MaybeSendSync + 'static,
    Publisher: ReplyPublisher<Def::Context> + 'static,
    Size: ReplyLoss + 'static,
    State: MaybeSendSync,
{
    type Answering<Pipeline: PublishPipeline + 'static> =
        DeserializedBatch<M, F, Answered<Def, Publisher, Pipeline, Size>, Answers<Size>>;

    fn answering<Pipeline: PublishPipeline + 'static>(
        handler: BatchPublishingHandler<Def, DecodeCodec, Publisher, Pipeline, Size>,
    ) -> Self::Answering<Pipeline> {
        let decode = handler.decode;
        DeserializedBatch::over(answered(handler)).with_decode(decode)
    }
}

impl<T, Src, Conn> BatchLane<Lend<Src, Conn>> for Carried<T>
where
    T: Clone + MaybeSendSync + 'static,
{
    type Injecting<Def: BatchInjectDef, M> = CarriedBatch<Src, Conn, T, Injected<Def>, Injects>;

    fn injecting<Def: BatchInjectDef, M>(
        handler: BatchInjectHandler<Def, Lend<Src, Conn>>,
    ) -> Self::Injecting<Def, M> {
        let decode = handler.decode;
        CarriedBatch::over(Injected {
            def: handler.def,
            injections: handler.injections,
        })
        .with_decode(decode)
    }

    // No codec reads the values, so the registration reports none, as the plain carried batch
    // does.
    #[cfg(ruststream_alloc)]
    fn described(meta: HandlerMetadata) -> HandlerMetadata {
        meta
    }
}

impl<T, Src, Conn, Def, Publisher, Size, Batch, M, State>
    AnswersBatches<Def, Lend<Src, Conn>, Publisher, Size, Batch, State> for Carried<T>
where
    T: Clone + MaybeSendSync + 'static,
    Src: SourceCarriesBatch<T, Conn, Batch = Batch> + 'static,
    Conn: 'static,
    Batch: BatchSlot<Message = M>,
    M: Settle,
    Def: BatchPublishingDef + BatchPublishingCall<State, T> + 'static,
    Def::Injections: MaybeSendSync + 'static,
    Def::Reply: Serialize + MaybeSendSync,
    Def::Context: BuildBatchContext<Batch> + BuildBatchContext<M> + MaybeSendSync + 'static,
    Publisher: ReplyPublisher<Def::Context> + 'static,
    Size: ReplyLoss + 'static,
    State: MaybeSendSync,
{
    type Answering<Pipeline: PublishPipeline + 'static> =
        CarriedBatch<Src, Conn, T, Answered<Def, Publisher, Pipeline, Size>, Answers<Size>>;

    fn answering<Pipeline: PublishPipeline + 'static>(
        handler: BatchPublishingHandler<Def, Lend<Src, Conn>, Publisher, Pipeline, Size>,
    ) -> Self::Answering<Pipeline> {
        let decode = handler.decode;
        CarriedBatch::over(answered(handler)).with_decode(decode)
    }
}

/// The adapter the lane of `Def`'s input mounts it through with startup injections, resolved
/// with `DecodeCodec`, over deliveries of `M`.
pub(crate) type Injecting<Def, DecodeCodec, M> =
    <<Def as BatchInjectDef>::Input as BatchLane<DecodeCodec>>::Injecting<Def, M>;

#[cfg(test)]
mod tests {
    use alloc::format;
    use core::marker::PhantomData;

    use super::{Answers, Injects};

    /// The rooms carry no state, so they name themselves and nothing else.
    #[test]
    fn the_rooms_render_their_names_alone() {
        assert_eq!(format!("{Injects:?}"), "Injects { .. }");
        assert_eq!(
            format!("{:?}", Answers::<()>(PhantomData)),
            "Answers { .. }"
        );
    }
}
