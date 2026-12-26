//! What a batch element the handler never sees goes through: decoding, and the settlement the
//! decode policy gives what does not decode.

use core::fmt;

use ruststream_core::diag::warn;
use ruststream_core::{MaybeSendSync, MaybeSync};

use super::Collected;
#[cfg(feature = "otel")]
use super::record_batch_size;
use crate::batch::{BatchVec, Gather};
use crate::context::Context;
use crate::failure::FailurePolicy;
use crate::handler::HandlerResult;
use crate::host::{HostDetach, PrepareKept};
use crate::input::{DecodeWith, REPORTED};
use crate::redelivery::RetryCopies;
use crate::{BuildBatchContext, Settle};

/// Decodes each element of one raw batch independently into `values`, leaving in `batch` the
/// deliveries behind them: failures are settled per the `decode` [`FailurePolicy`] and never reach the
/// handler; the rest pass through, each decoded value paired with its delivery (`values[i]`
/// decodes element `i` of the batch). A `fail_fast` decode policy tears the service down
/// via `ctx` and drops the offending element so it is not requeued into the failure.
///
/// `values` is the caller's buffer, emptied before it is filled: a buffer that already has the
/// room for the batch reserves nothing, which is what keeps a batch off the allocator.
///
/// Takes `&mut Context` (rather than `&Context`) so the future stays `Send`: `Context` carries
/// post-settle hooks (boxed `Send` futures that are not `Sync`), so holding a shared `&Context`
/// across an `.await` would wrongly require `Context: Sync`.
// The `&mut` is for Send-ness, not mutation (only `&self` methods are called), so the lint fires.
#[allow(clippy::needless_pass_by_ref_mut)]
// `Send` exactly where the runner's host is: a multi-thread runner's `Detach` is `Sync`.
#[allow(clippy::future_not_send)]
pub(crate) async fn decode_batch<M, Input, DecodeCodec, C, S, Host>(
    batch: &mut Collected<M>,
    values: &mut BatchVec<Input::Owned>,
    codec: &DecodeCodec,
    decode: FailurePolicy,
    ctx: &mut Context<'_, C, S>,
    host: &Host,
) where
    M: Settle,
    Input: DecodeWith<DecodeCodec>,
    DecodeCodec: MaybeSync,
    C: BuildBatchContext<M> + MaybeSendSync + 'static,
    S: MaybeSendSync,
    Host: HostDetach<Kept: PrepareKept<C>, Retry: RetryCopies<C>>,
{
    let subscription = ctx.subscription();
    // Taken before the loop: the settle below awaits, and a borrow of `ctx` held across it would
    // demand `Context: Sync` (see the signature's note).
    let delivery = ctx.delivery();
    // Split, so a refusal is in `refused` as soon as it is made: a codec that panics half way
    // leaves those elements to the decode policy.
    let Collected {
        deliveries,
        refused,
        ..
    } = batch;
    decode_elements::<_, Input, _, _, _>(deliveries, values, refused, codec, decode, ctx);
    // Only batches that reach a handler count: a fully-rejected batch is short-circuited by the
    // callers and would skew the size distribution with zeros.
    #[cfg(feature = "otel")]
    if !values.is_empty() {
        record_batch_size(delivery.destination(subscription), values.len());
    }
    if batch.refused.is_empty() {
        return;
    }
    // A rejected element is settled before the handler runs, as it always was.
    batch.set_aside();
    batch.settle_aside(subscription, delivery, host).await;
}

/// The decoding half of [`decode_batch`]: fills `values` with what decodes, and puts each element
/// that does not into `refused` as its index into `batch` and its settlement, in order.
#[inline]
fn decode_elements<M, Input, DecodeCodec, C, S>(
    batch: &[M],
    values: &mut BatchVec<Input::Owned>,
    refused: &mut BatchVec<(usize, HandlerResult)>,
    codec: &DecodeCodec,
    decode: FailurePolicy,
    ctx: &Context<'_, C, S>,
) where
    M: Settle,
    Input: DecodeWith<DecodeCodec>,
{
    values.clear();
    #[cfg(ruststream_alloc)]
    values.reserve(batch.len());
    // `refused` stays empty while every element decodes, and an empty `Vec` holds no buffer: a
    // batch that decodes whole is handed on exactly as it was delivered, so the accepted
    // deliveries cost nothing to carry.
    for (index, msg) in batch.iter().enumerate() {
        if let Some(outcome) = reported(msg, Input::input_label(), decode, ctx) {
            refused.put((index, outcome));
            continue;
        }
        match Input::decode(codec, msg) {
            Ok(value) => values.put(value),
            Err(err) => {
                warn!(
                    target: "ruststream::dispatch",
                    subscription = %ctx.subscription(),
                    message_type = Input::input_label(),
                    error = %err,
                    "codec decode failed",
                );
                refused.put((index, rejection(&err, "batch decode failed", decode, ctx)));
            }
        }
    }
}

/// The settlement of a batch element its broker reports as undecodable
/// ([`IncomingMessage::decode_error`]), logged with the subscription, the element type and the
/// reported error; `None` where the broker reports nothing and the lane reads the element itself.
///
/// Every batch lane asks here before it reads an element, so the handler never sees one its broker
/// refused. A broker that keeps the default reports nothing, and the check folds away.
pub(crate) fn reported<M, C, S>(
    msg: &M,
    message_type: &str,
    decode: FailurePolicy,
    ctx: &Context<'_, C, S>,
) -> Option<HandlerResult>
where
    M: Settle,
{
    let err = msg.decode_error()?;
    warn!(
        target: "ruststream::dispatch",
        subscription = %ctx.subscription(),
        message_type,
        error = %err,
        "{}",
        REPORTED,
    );
    Some(rejection(err, "batch decode failed", decode, ctx))
}

/// The settlement of one delivery the handler will never see, per the subscriber's decode policy.
/// Shared by the payload decode, the header contract and a delivery its broker could not read,
/// single or in a batch, which are the same class of bad external input. Not `async`: the outcome
/// is decided before the delivery is settled, so the borrowed error never crosses an await.
pub(crate) fn rejection<C, S>(
    err: &impl fmt::Display,
    reason: &str,
    decode: FailurePolicy,
    ctx: &Context<'_, C, S>,
) -> HandlerResult {
    match decode {
        FailurePolicy::FailFast => {
            ctx.fail_fast_with(reason, err);
            HandlerResult::drop()
        }
        other => other.settlement().unwrap_or_else(HandlerResult::drop),
    }
}

#[cfg(all(test, feature = "json"))]
mod tests {
    use alloc::vec::Vec;
    use core::future::ready;
    use core::num::NonZeroUsize;

    use ruststream::memory::{MemoryBroker, MemoryMessage};
    use ruststream_core::__alloc::bytes::BytesMut;
    use ruststream_core::{EncodeBuf, Places};
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use tokio_util::task::TaskTracker;

    use crate::batch::tests::taken_for;
    use crate::batch::typed_batch;
    use crate::codec::{Codec, CodecError, JsonCodec};
    use crate::context::Context;
    use crate::dispatch::Delivery;
    use crate::failure::{FailurePolicies, FailurePolicy};
    use crate::handler::HandlerOutcome;
    use crate::testkit::batch::{publish_payloads, pull_batch};
    use crate::testkit::{Shutdown, Tracked};
    use crate::{DispatchFailure, IncomingMessage, Settle, run_batch};

    /// A codec that refuses what is not JSON, as `JsonCodec` does, and panics on `boom`.
    #[derive(Debug, Clone, Copy)]
    struct PanicsOnBoom;

    impl Codec for PanicsOnBoom {
        type Frame<'a> = <JsonCodec as Codec>::Frame<'a>;

        fn frame<'a>(&'a self, payload: &'a [u8]) -> Result<Self::Frame<'a>, CodecError> {
            JsonCodec.frame(payload)
        }

        fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
            JsonCodec.encode(value)
        }

        fn encode_into<T: Serialize>(
            &self,
            value: &T,
            buf: &mut BytesMut,
        ) -> Result<(), CodecError> {
            JsonCodec.encode_into(value, buf)
        }

        fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
            assert_ne!(bytes, b"boom", "the codec panics on this payload");
            JsonCodec.decode(bytes)
        }
    }

    /// A panic half way through decoding leaves the refusals made before it to the decode policy: the
    /// panic policy settles the rest alone.
    #[tokio::test]
    async fn a_codec_panic_leaves_the_earlier_refusal_to_the_decode_policy() {
        let broker = MemoryBroker::new();
        let mut sub = broker.subscribe("half-decoded");
        publish_payloads(&broker, "half-decoded", &[b"not json", b"boom", b"3"]).await;

        let handler = typed_batch(PanicsOnBoom, |_batch: &[u32], _ctx: &mut Context| {
            ready(HandlerOutcome::ack())
        })
        .with_decode(FailurePolicy::Skip);
        let failure = DispatchFailure::new(
            FailurePolicies::default()
                .with_decode(FailurePolicy::Skip)
                .with_panic(FailurePolicy::Retry),
            Shutdown::new(),
        );
        let size = NonZeroUsize::new(4).unwrap();
        let mut slot = pull_batch(&mut sub).await;
        assert_eq!(slot.len(), 3);
        let mut taken = taken_for::<_, Vec<MemoryMessage>>(&handler, size);
        run_batch(
            &handler,
            &mut slot,
            &mut taken,
            &mut Vec::new(),
            &mut EncodeBuf::new(),
            Places::none(),
            "half-decoded",
            &(),
            &Delivery::empty(),
            &Tracked(TaskTracker::new()),
            &failure,
        )
        .await;

        let redelivered = pull_batch(&mut sub).await;
        let payloads: Vec<&[u8]> = redelivered.iter().map(IncomingMessage::payload).collect();
        assert_eq!(payloads, [b"boom".as_slice(), b"3".as_slice()]);
        for msg in redelivered {
            Settle::ack(msg).await.unwrap();
        }
    }
}
