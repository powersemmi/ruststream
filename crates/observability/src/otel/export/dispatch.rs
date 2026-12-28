//! The dispatch instruments and the two layers that record them.

use std::borrow::Cow;
use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter, UpDownCounter};

use ruststream_core::{HeaderMap, Publisher, Str};
use ruststream_runtime::HandlerResult;
use ruststream_runtime::{
    BlanketLayer, Context, Handler, HandlerOutcome, HeadersOptional, Layer, Outgoing, PublishLayer,
    PublishNext, PublishPipeline,
};

use super::{PUBLISH_TIME_HEADER, SEMCONV_DURATION_BUCKETS, Shared};
use crate::by_name::{ByName, CAPACITY};

/// The dispatch instruments, shared by both middleware.
pub(super) struct Instruments {
    system: Option<KeyValue>,
    /// The attribute sets of every destination a delivery or a publish has named.
    destinations: ByName<Attributes>,
    consumed: Counter<u64>,
    process_duration: Histogram<f64>,
    processed: Counter<u64>,
    in_flight: UpDownCounter<i64>,
    queue_time: Histogram<f64>,
    decode_failures: Counter<u64>,
    panics: Counter<u64>,
    sent: Counter<u64>,
    operation_duration: Histogram<f64>,
    payload_size: Histogram<u64>,
}

impl Instruments {
    pub(super) fn new(meter: &Meter, system: Option<String>) -> Self {
        Self {
            system: system.map(|s| KeyValue::new("messaging.system", Arc::<str>::from(s))),
            destinations: ByName::new(CAPACITY),
            consumed: meter
                .u64_counter("messaging.client.consumed.messages")
                .with_unit("{message}")
                .with_description("Deliveries received, per handler.")
                .build(),
            process_duration: meter
                .f64_histogram("messaging.process.duration")
                .with_unit("s")
                .with_boundaries(SEMCONV_DURATION_BUCKETS.to_vec())
                .with_description("Handler processing time, per handler.")
                .build(),
            processed: meter
                .u64_counter("ruststream.messages.processed")
                .with_unit("{message}")
                .with_description("Settled deliveries by outcome, per handler.")
                .build(),
            in_flight: meter
                .i64_up_down_counter("ruststream.messages.in_flight")
                .with_unit("{message}")
                .with_description("Deliveries currently inside handlers, per handler.")
                .build(),
            queue_time: meter
                .f64_histogram("ruststream.message.queue_time")
                .with_unit("s")
                .with_boundaries(SEMCONV_DURATION_BUCKETS.to_vec())
                .with_description(
                    "Time from publish to handler start, where the publish stamped its \
                     timestamp header.",
                )
                .build(),
            decode_failures: meter
                .u64_counter("ruststream.messages.decode_failures")
                .with_unit("{message}")
                .with_description("Deliveries whose payload failed to decode, per handler.")
                .build(),
            panics: meter
                .u64_counter("ruststream.messages.panics")
                .with_unit("{message}")
                .with_description("Handler invocations that panicked, per handler.")
                .build(),
            sent: meter
                .u64_counter("messaging.client.sent.messages")
                .with_unit("{message}")
                .with_description("Messages published, split by error.type on failures.")
                .build(),
            operation_duration: meter
                .f64_histogram("messaging.client.operation.duration")
                .with_unit("s")
                .with_boundaries(SEMCONV_DURATION_BUCKETS.to_vec())
                .with_description("Duration of the publish operation.")
                .build(),
            payload_size: meter
                .u64_histogram("ruststream.message.payload.size")
                .with_unit("By")
                .with_description("Published payload sizes (direction attribute).")
                .build(),
        }
    }

    /// The attribute sets of `destination`, built the first time it is named. Past the
    /// destinations kept, only the shared set is built, and a message adds the one set it records.
    fn attributes(&self, destination: &str) -> Sets<'_> {
        let system = self.system.as_ref();
        self.destinations
            .get(destination, |name| Attributes::new(name, system))
            .map_or_else(|| Sets::Once(base_set(destination, system)), Sets::Kept)
    }
}

/// The `outcome` values of `ruststream.messages.processed`, in the order
/// [`Attributes::processed`] indexes them.
const OUTCOMES: [&str; 4] = ["ack", "nack_requeue", "nack_drop", "retry_after"];

/// Every attribute set the dispatch metrics record one destination under.
struct Attributes {
    /// The destination plus, when configured, the messaging system.
    base: Vec<KeyValue>,
    /// `base` plus the settlement `outcome`, one per entry of [`OUTCOMES`].
    processed: [Vec<KeyValue>; 4],
    /// `base` plus `direction`, for the published payload size.
    payload: Vec<KeyValue>,
    /// `base` plus `error.type`, for a publish that failed.
    failed: Vec<KeyValue>,
}

impl Attributes {
    fn new(destination: &str, system: Option<&KeyValue>) -> Self {
        let base = base_set(destination, system);
        let processed = OUTCOMES.map(|outcome| extended(&base, outcome_attribute(outcome)));
        let payload = extended(&base, payload_attribute());
        let failed = extended(&base, failure_attribute());
        Self {
            base,
            processed,
            payload,
            failed,
        }
    }

    /// The set `ruststream.messages.processed` counts a delivery settled with `result` under.
    const fn processed(&self, result: HandlerResult) -> &[KeyValue] {
        self.processed[outcome_slot(result)].as_slice()
    }
}

/// The index into [`OUTCOMES`] of a delivery settled with `result`.
const fn outcome_slot(result: HandlerResult) -> usize {
    match result {
        HandlerResult::Ack => 0,
        HandlerResult::Nack { requeue: true } => 1,
        HandlerResult::Nack { requeue: false } => 2,
        HandlerResult::NackAfter { .. } => 3,
    }
}

/// The destination plus, when configured, the messaging system, with room for the one attribute
/// a set adds to it.
fn base_set(destination: &str, system: Option<&KeyValue>) -> Vec<KeyValue> {
    let mut base = Vec::with_capacity(3);
    base.push(KeyValue::new(
        "messaging.destination.name",
        Arc::<str>::from(destination),
    ));
    base.extend(system.cloned());
    base
}

/// `base` with `extra` after it, in one allocation.
fn extended(base: &[KeyValue], extra: KeyValue) -> Vec<KeyValue> {
    let mut set = Vec::with_capacity(base.len() + 1);
    set.extend_from_slice(base);
    set.push(extra);
    set
}

fn outcome_attribute(outcome: &'static str) -> KeyValue {
    KeyValue::new("outcome", outcome)
}

fn payload_attribute() -> KeyValue {
    KeyValue::new("direction", "publish")
}

/// The error's own message is unbounded, remote-derived text: putting it in an attribute mints a
/// fresh time series per distinct failure until the SDK's cardinality cap collapses the
/// instrument. Semconv's `_OTHER` marks the failure dimension; the message itself belongs to logs
/// and the publish span.
fn failure_attribute() -> KeyValue {
    KeyValue::new("error.type", "_OTHER")
}

/// The attribute sets one message records under: its destination's kept sets, or, past the
/// destinations kept, the shared set alone, which the message extends with the one attribute
/// each record adds.
enum Sets<'a> {
    Kept(&'a Attributes),
    Once(Vec<KeyValue>),
}

impl Sets<'_> {
    /// The destination plus, when configured, the messaging system.
    fn base(&self) -> &[KeyValue] {
        match self {
            Self::Kept(attrs) => &attrs.base,
            Self::Once(base) => base,
        }
    }

    /// The set `ruststream.messages.processed` counts a delivery settled with `result` under.
    fn processed(&self, result: HandlerResult) -> Cow<'_, [KeyValue]> {
        match self {
            Self::Kept(attrs) => Cow::Borrowed(attrs.processed(result)),
            Self::Once(base) => Cow::Owned(extended(
                base,
                outcome_attribute(OUTCOMES[outcome_slot(result)]),
            )),
        }
    }

    /// The set the published payload size is recorded under.
    fn payload(&self) -> Cow<'_, [KeyValue]> {
        match self {
            Self::Kept(attrs) => Cow::Borrowed(&attrs.payload),
            Self::Once(base) => Cow::Owned(extended(base, payload_attribute())),
        }
    }

    /// The set a failed publish is counted under.
    fn failed(&self) -> Cow<'_, [KeyValue]> {
        match self {
            Self::Kept(attrs) => Cow::Borrowed(&attrs.failed),
            Self::Once(base) => Cow::Owned(extended(base, failure_attribute())),
        }
    }
}

/// Parses the publish timestamp header into the queue time relative to now, if present and sane.
fn queue_time_seconds(headers: &HeaderMap) -> Option<f64> {
    let stamped: u128 = headers.get_str(PUBLISH_TIME_HEADER)?.parse().ok()?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis();
    let elapsed_millis = now.checked_sub(stamped)?;
    #[allow(clippy::cast_precision_loss)] // Millisecond spans fit f64 comfortably.
    Some(elapsed_millis as f64 / 1000.0)
}

/// The [`Layer`] handed out by [`Otel::consume_layer`](super::Otel::consume_layer).
#[derive(Clone)]
pub struct OtelConsumeLayer {
    pub(super) shared: Arc<Shared>,
}

impl fmt::Debug for OtelConsumeLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtelConsumeLayer").finish_non_exhaustive()
    }
}

impl<H> Layer<H> for OtelConsumeLayer {
    type Handler = OtelConsumeHandler<H>;

    fn layer(&self, inner: H) -> Self::Handler {
        OtelConsumeHandler {
            inner,
            shared: Arc::clone(&self.shared),
        }
    }
}

impl BlanketLayer for OtelConsumeLayer {
    fn apply<M, C, S, H>(&self, handler: H) -> impl Handler<M, C, S> + 'static
    where
        M: Send + Sync + 'static,
        C: Send + 'static,
        S: Send + Sync + 'static,
        H: Handler<M, C, S> + 'static,
    {
        self.layer(handler)
    }
}

/// The handler wrapper produced by [`OtelConsumeLayer`].
#[derive(Clone)]
pub struct OtelConsumeHandler<H> {
    inner: H,
    shared: Arc<Shared>,
}

impl<H> fmt::Debug for OtelConsumeHandler<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtelConsumeHandler").finish_non_exhaustive()
    }
}

impl<M, C, S, H> Handler<M, C, S> for OtelConsumeHandler<H>
where
    M: Sync,
    C: Send,
    S: Send + Sync,
    H: Handler<M, C, S>,
{
    fn handle(
        &self,
        msg: &M,
        ctx: &mut Context<'_, C, S>,
    ) -> impl Future<Output = HandlerOutcome> + Send {
        // Looked up before the body borrows the context, and kept by reference for the whole
        // delivery: the sets of a destination are built once, the first time it is named.
        let recording = self.shared.instruments().map(|instruments| {
            (
                instruments,
                instruments.attributes(ctx.name()),
                queue_time_seconds(ctx.headers()),
            )
        });
        async move {
            let Some((instruments, attrs, queue_time)) = recording else {
                return self.inner.handle(msg, ctx).await;
            };
            instruments.consumed.add(1, attrs.base());
            if let Some(seconds) = queue_time {
                instruments.queue_time.record(seconds, attrs.base());
            }
            instruments.in_flight.add(1, attrs.base());
            let started = Instant::now();
            let settle = {
                // The decrement rides Drop so an unwinding handler (caught one level up by the
                // dispatch failure policy) or a cancelled dispatch cannot leak the increment.
                let _in_flight = InFlightGuard {
                    instruments,
                    attrs: attrs.base(),
                };
                self.inner.handle(msg, ctx).await
            };
            // The decode adapter (wrapped by this layer) marks the context when the payload did
            // not decode.
            if ctx.decode_failed() {
                instruments.decode_failures.add(1, attrs.base());
            }
            instruments
                .process_duration
                .record(started.elapsed().as_secs_f64(), attrs.base());
            instruments
                .processed
                .add(1, &attrs.processed(settle.outcome()));
            settle
        }
    }
}

/// Balances the `ruststream.messages.in_flight` up-down counter via `Drop`.
struct InFlightGuard<'a> {
    instruments: &'a Instruments,
    attrs: &'a [KeyValue],
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.instruments.in_flight.add(-1, self.attrs);
        // A panicking handler unwinds through this Drop (the handler future's live locals are
        // dropped as part of the unwind) before the dispatch loop's catch_unwind resolves it, so
        // this counts exactly one panic per unwound delivery.
        if thread::panicking() {
            self.instruments.panics.add(1, self.attrs);
        }
    }
}

/// The publish middleware handed out by [`Otel::publish_layer`](super::Otel::publish_layer).
#[derive(Clone)]
pub struct OtelPublishLayer {
    pub(super) shared: Arc<Shared>,
    pub(super) stamp_publish_time: bool,
}

impl HeadersOptional for OtelPublishLayer {}

impl fmt::Debug for OtelPublishLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtelPublishLayer").finish_non_exhaustive()
    }
}

impl PublishLayer for OtelPublishLayer {
    const COUNTS_ON_HEADERS: bool = false;

    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), Box<dyn StdError + Send + Sync>>> + Send + 'a {
        if self.stamp_publish_time
            && next.carries_headers(out.name())
            && let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH)
        {
            out.headers_mut().insert(
                Str::from_static(PUBLISH_TIME_HEADER),
                now.as_millis().to_string(),
            );
        }
        // The message moves into the rest of the pipeline, so the destination's sets are looked
        // up while its name is still readable and kept by reference past the send.
        let recording = self.shared.instruments().map(|instruments| {
            #[allow(clippy::cast_possible_truncation)] // Payloads beyond u64 bytes do not exist.
            let payload_bytes = out.payload().len() as u64;
            (
                instruments,
                instruments.attributes(out.name()),
                payload_bytes,
            )
        });
        async move {
            let Some((instruments, attrs, payload_bytes)) = recording else {
                return next.run(out).await;
            };
            instruments
                .payload_size
                .record(payload_bytes, &attrs.payload());
            let started = Instant::now();
            let result = next.run(out).await;
            instruments
                .operation_duration
                .record(started.elapsed().as_secs_f64(), attrs.base());
            if result.is_ok() {
                instruments.sent.add(1, attrs.base());
            } else {
                instruments.sent.add(1, &attrs.failed());
            }
            result
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use opentelemetry_sdk::metrics::data::{ResourceMetrics, ScopeMetrics};
    use opentelemetry_sdk::metrics::{Instrument, Stream};

    use super::super::Otel;
    use super::*;

    #[test]
    fn every_settlement_counts_under_its_outcome() {
        let attrs = Attributes::new("orders", None);
        let outcome = |result| {
            let set = attrs.processed(result);
            assert_eq!(
                set[0].value.as_str(),
                "orders",
                "the destination leads every set"
            );
            set.last()
                .expect("the outcome closes the set")
                .value
                .as_str()
                .into_owned()
        };
        assert_eq!(outcome(HandlerResult::Ack), "ack");
        assert_eq!(
            outcome(HandlerResult::Nack { requeue: true }),
            "nack_requeue"
        );
        assert_eq!(outcome(HandlerResult::Nack { requeue: false }), "nack_drop");
        assert_eq!(
            outcome(HandlerResult::retry_after(Duration::from_secs(1))),
            "retry_after"
        );
    }

    #[test]
    fn a_destination_past_the_kept_ones_records_the_same_sets() {
        let system = KeyValue::new("messaging.system", "memory");
        let kept = Attributes::new("orders", Some(&system));
        let once = Sets::Once(base_set("orders", Some(&system)));
        assert_eq!(once.base(), kept.base.as_slice());
        assert_eq!(&*once.payload(), kept.payload.as_slice());
        assert_eq!(&*once.failed(), kept.failed.as_slice());
        for result in [
            HandlerResult::Ack,
            HandlerResult::Nack { requeue: true },
            HandlerResult::Nack { requeue: false },
            HandlerResult::retry_after(Duration::from_secs(1)),
        ] {
            assert_eq!(&*once.processed(result), kept.processed(result));
        }
    }

    #[test]
    fn queue_time_ignores_absent_garbage_and_future_stamps() {
        let empty = HeaderMap::new();
        assert_eq!(queue_time_seconds(&empty), None);

        let mut garbage = HeaderMap::new();
        garbage.insert(PUBLISH_TIME_HEADER, "not-a-number");
        assert_eq!(queue_time_seconds(&garbage), None);

        // A stamp from the future would need a negative duration; it is dropped instead.
        let mut future = HeaderMap::new();
        future.insert(PUBLISH_TIME_HEADER, u128::MAX.to_string());
        assert_eq!(queue_time_seconds(&future), None);

        let mut sane = HeaderMap::new();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        sane.insert(PUBLISH_TIME_HEADER, (now - 1_500).to_string());
        let seconds = queue_time_seconds(&sane).expect("a past stamp must produce a queue time");
        assert!(
            seconds >= 1.0,
            "expected at least a second of lag, got {seconds}"
        );
    }

    #[test]
    fn a_view_overrides_the_advised_buckets() {
        use opentelemetry::metrics::MeterProvider as _;
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{Aggregation, InMemoryMetricExporter};

        let exporter = InMemoryMetricExporter::default();
        let provider = Otel::builder()
            .view(|instrument: &Instrument| {
                (instrument.name() == "ruststream.message.queue_time").then(|| {
                    Stream::builder()
                        .with_aggregation(Aggregation::ExplicitBucketHistogram {
                            boundaries: vec![1.0, 60.0],
                            record_min_max: false,
                        })
                        .build()
                        .ok()
                })?
            })
            .meter_provider_builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let instruments = Instruments::new(&provider.meter("ruststream"), None);
        instruments.queue_time.record(0.5, &[]);
        instruments.process_duration.record(0.5, &[]);
        provider.force_flush().expect("flush failed");

        let bounds = |name: &str| -> Vec<f64> {
            exporter
                .get_finished_metrics()
                .expect("exporter drained")
                .iter()
                .flat_map(ResourceMetrics::scope_metrics)
                .flat_map(ScopeMetrics::metrics)
                .filter(|metric| metric.name() == name)
                .flat_map(|metric| match metric.data() {
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                        .data_points()
                        .flat_map(|point| point.bounds().collect::<Vec<_>>())
                        .collect::<Vec<_>>(),
                    _ => Vec::new(),
                })
                .collect()
        };
        assert_eq!(bounds("ruststream.message.queue_time"), vec![1.0, 60.0]);
        assert_eq!(
            bounds("messaging.process.duration"),
            SEMCONV_DURATION_BUCKETS.to_vec(),
            "an instrument the view does not match keeps its advised buckets",
        );
    }
}
