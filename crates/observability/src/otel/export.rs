//! OpenTelemetry SDK integration (`otel` feature): OTLP export for traces and metrics, and
//! per-handler dispatch metrics after the messaging semantic conventions.
//!
//! [Export][export] shows it wired into a service; [`Otel`] lists the instruments it records.
//!
//! [export]: https://powersemmi.github.io/ruststream/latest/components/observability/otel-export/

use std::error::Error as StdError;
use std::fmt;
use std::sync::{Arc, OnceLock};

use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{KeyValue, global};
use opentelemetry_otlp::{ExporterBuildError, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Instrument, MeterProviderBuilder, SdkMeterProvider, Stream};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use thiserror::Error;
#[cfg(not(feature = "logging"))]
use tracing_subscriber::layer::SubscriberExt;
#[cfg(not(feature = "logging"))]
use tracing_subscriber::util::SubscriberInitExt;

#[cfg(feature = "poll-diagnostics")]
use ruststream_runtime::PollDiagnostics;
use ruststream_runtime::bind_batch_size;
use ruststream_runtime_tokio::{HealthProbe, HealthState};

mod dispatch;
mod running;

pub use dispatch::{OtelConsumeHandler, OtelConsumeLayer, OtelPublishLayer};
pub use running::RunningOtel;

use dispatch::Instruments;

#[cfg(feature = "logging")]
use crate::subscriber;

/// Header carrying the publish wall-clock time (unix milliseconds, ASCII decimal).
///
/// Stamped by [`Otel::publish_layer`]; the consume side turns it into the
/// `ruststream.message.queue_time` histogram, a broker-agnostic consumer-lag proxy. Deliveries
/// without the header (foreign producers) simply record no queue time.
pub const PUBLISH_TIME_HEADER: &str = "x-ruststream-published-at";

/// The advisory bucket boundaries the messaging semantic conventions prescribe for duration
/// histograms, in seconds.
const SEMCONV_DURATION_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// An error from [`Otel::start`] (and [`OtelBuilder::init`], which calls it).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum OtelInitError {
    /// Building an OTLP exporter failed (bad endpoint, TLS configuration).
    #[error("failed to build the OTLP exporter")]
    Exporter(#[from] ExporterBuildError),
    /// A global `tracing` subscriber this integration cannot join was already installed (one of
    /// the service's own, or the bridge of an earlier start), so the span bridge cannot be.
    ///
    /// Install the bridge into your own subscriber stack instead, or build with
    /// [`tracing_bridge(false)`](OtelBuilder::tracing_bridge).
    #[error("a tracing subscriber is already installed")]
    TracingInit(#[source] Box<dyn StdError + Send + Sync + 'static>),
}

/// Builder for [`Otel`]; obtained from [`Otel::builder`].
#[derive(Debug, Default)]
#[must_use]
pub struct OtelBuilder {
    service_name: Option<String>,
    endpoint: Option<String>,
    messaging_system: Option<String>,
    attributes: Vec<KeyValue>,
    views: Views,
    tracing_bridge: bool,
    stamp_publish_time: bool,
}

type View = Arc<dyn Fn(&Instrument) -> Option<Stream> + Send + Sync>;

/// The views [`Otel::start`] registers on the meter provider, in the order added.
#[derive(Clone, Default)]
struct Views(Vec<View>);

impl fmt::Debug for Views {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Views").field("len", &self.0.len()).finish()
    }
}

impl OtelBuilder {
    fn new() -> Self {
        Self {
            tracing_bridge: true,
            stamp_publish_time: true,
            ..Self::default()
        }
    }

    /// The `service.name` resource attribute every exported span and metric carries.
    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = Some(name.into());
        self
    }

    /// The OTLP/gRPC endpoint, scheme included: `http://collector:4317`.
    ///
    /// A plaintext collector takes `http://`. An `https://` endpoint needs the TLS features of
    /// `opentelemetry-otlp` enabled in the service's own manifest, or [`Otel::start`] returns
    /// [`OtelInitError::Exporter`]. An endpoint without a scheme is read as `https://`, unless
    /// `OTEL_EXPORTER_OTLP_INSECURE=true` makes it `http://`. When not set, the exporter takes
    /// its standard environment configuration (`OTEL_EXPORTER_OTLP_ENDPOINT`, default
    /// `http://localhost:4317`).
    pub fn otlp_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// The `messaging.system` attribute stamped on every dispatch metric (for example `kafka`,
    /// `rabbitmq`, `nats`, `memory`). The core cannot derive it broker-agnostically, so it is
    /// omitted when not set.
    pub fn messaging_system(mut self, system: impl Into<String>) -> Self {
        self.messaging_system = Some(system.into());
        self
    }

    /// An extra resource attribute (team, environment, region).
    pub fn attribute(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.attributes
            .push(KeyValue::new(key.into(), value.into()));
        self
    }

    /// A metric view for the meter provider [`Otel::start`] builds: the OpenTelemetry way to
    /// change how an instrument is aggregated, renamed or dropped.
    ///
    /// The duration histograms carry the bucket boundaries the messaging semantic conventions
    /// advise (5 ms to 10 s). A view overrides them for one instrument, or turns a histogram
    /// into a base-2 exponential one that needs no boundaries at all. The SDK applies the views
    /// in the order they are added; an instrument no view matches keeps its advised
    /// aggregation.
    ///
    /// [`attach`](Self::attach) takes a caller-built provider, so views for that path go on
    /// the caller's own `SdkMeterProvider::builder()`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use opentelemetry_sdk::metrics::{Aggregation, Instrument, Stream};
    /// use ruststream::otel::{Otel, OtelInitError, RunningOtel};
    /// use ruststream::runtime::{App, AppInfo, RustStream};
    ///
    /// struct AppState {
    ///     telemetry: RunningOtel,
    /// }
    ///
    /// fn app() -> impl App {
    ///     // Queue time in this service runs to minutes, past the advised boundaries.
    ///     let otel = Otel::builder()
    ///         .service_name("orders-svc")
    ///         .view(|instrument: &Instrument| {
    ///             (instrument.name() == "ruststream.message.queue_time").then(|| {
    ///                 Stream::builder()
    ///                     .with_aggregation(Aggregation::ExplicitBucketHistogram {
    ///                         boundaries: vec![0.001, 0.01, 0.1, 1.0, 10.0, 60.0],
    ///                         record_min_max: true,
    ///                     })
    ///                     .build()
    ///                     .ok()
    ///             })?
    ///         })
    ///         .build();
    ///     RustStream::new(AppInfo::new("orders-svc", "0.1.0"))
    ///         .layer(otel.consume_layer())
    ///         .on_startup(async move |()| {
    ///             let telemetry = otel.start()?;
    ///             Ok::<_, OtelInitError>(AppState { telemetry })
    ///         })
    ///         .after_shutdown(async move |state| state.telemetry.shutdown().await)
    /// }
    /// ```
    pub fn view<V>(mut self, view: V) -> Self
    where
        V: Fn(&Instrument) -> Option<Stream> + Send + Sync + 'static,
    {
        self.views.0.push(Arc::new(view));
        self
    }

    /// Whether [`Otel::start`] installs a global `tracing` subscriber bridging spans into
    /// OpenTelemetry (default `true`). With the `logging` feature, the bridge and the console
    /// logger share one subscriber, whichever of them is installed first, and the log filter
    /// applies to the spans the bridge exports. Disable to compose the bridge into a subscriber
    /// stack of your own.
    pub const fn tracing_bridge(mut self, enabled: bool) -> Self {
        self.tracing_bridge = enabled;
        self
    }

    /// Whether [`Otel::publish_layer`] stamps [`PUBLISH_TIME_HEADER`] onto outgoing messages
    /// (default `true`), which is what feeds the consume side's queue-time histogram. A message
    /// for a destination that keeps no headers
    /// ([`Publisher::carries_headers`](ruststream_core::Publisher::carries_headers)) leaves
    /// without it.
    pub const fn stamp_publish_time(mut self, enabled: bool) -> Self {
        self.stamp_publish_time = enabled;
        self
    }

    /// The integration, configured and not yet started: no exporter is built and no I/O runs,
    /// so it needs no runtime and the app takes its layers while it is built.
    ///
    /// [`Otel::start`] builds the exporters once the runtime runs, from the app's `on_startup`
    /// hook, before the brokers connect, and returns the [`RunningOtel`] the app keeps in its
    /// state. The layers record from then on.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use ruststream::memory::prelude::*;
    /// use ruststream::otel::{Otel, OtelInitError, RunningOtel};
    ///
    /// struct AppState {
    ///     telemetry: RunningOtel,
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let otel = Otel::builder()
    ///         .service_name("orders-svc")
    ///         .otlp_endpoint("http://collector:4317")
    ///         .build();
    ///     RustStream::new(AppInfo::new("orders-svc", "0.1.0"))
    ///         .layer(otel.consume_layer())
    ///         .publish_layer(otel.publish_layer())
    ///         .on_startup(async move |()| {
    ///             let telemetry = otel.start()?;
    ///             Ok::<_, OtelInitError>(AppState { telemetry })
    ///         })
    ///         .after_shutdown(async move |state| state.telemetry.shutdown().await)
    ///         .with_broker(MemoryBroker::new(), |b| b)
    /// }
    /// ```
    #[must_use]
    pub fn build(self) -> Otel {
        self.into_otel(Providers::Otlp)
    }

    fn into_otel(self, providers: Providers) -> Otel {
        Otel {
            config: self,
            providers,
            pending: Vec::new(),
            shared: Arc::new(Shared::default()),
        }
    }

    /// Builds the integration and [starts](Otel::start) it at once, for an app that calls it
    /// inside a running Tokio runtime (a hand-written `#[tokio::main]`). The [`RunningOtel`]
    /// hands out the layers and flushes the export at the end.
    ///
    /// The OTLP exporter needs the runtime when it is built: called before the runtime starts,
    /// this panics. An app built by `#[ruststream::app]` or `run_main` uses [`build`](Self::build)
    /// and calls [`Otel::start`] from its `on_startup` hook.
    ///
    /// # Errors
    ///
    /// The errors of [`Otel::start`].
    ///
    /// # Panics
    ///
    /// When no Tokio runtime is running on the calling thread.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::error::Error;
    ///
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::otel::Otel;
    /// use ruststream::runtime::{AppInfo, RustStream};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let otel = Otel::builder().service_name("orders-svc").init()?;
    ///     let running = RustStream::new(AppInfo::new("orders-svc", "0.1.0"))
    ///         .layer(otel.consume_layer())
    ///         .with_broker(MemoryBroker::new(), |b| b)
    ///         .start()
    ///         .await?;
    ///     running.shutdown().await?;
    ///     otel.shutdown().await?;
    ///     Ok(())
    /// }
    /// ```
    pub fn init(self) -> Result<RunningOtel, OtelInitError> {
        self.build().start()
    }

    /// The meter provider builder `start` begins from: the registered views, and nothing that
    /// needs a collector, so a test can finish it with an in-memory exporter.
    fn meter_provider_builder(&self) -> MeterProviderBuilder {
        self.views
            .0
            .iter()
            .cloned()
            .fold(SdkMeterProvider::builder(), |builder, view| {
                builder.with_view(move |instrument: &Instrument| view(instrument))
            })
    }

    /// The OTLP providers, exporters included: the step that needs a running Tokio runtime.
    fn otlp_providers(&self) -> Result<(SdkTracerProvider, SdkMeterProvider), OtelInitError> {
        let mut resource = Resource::builder();
        if let Some(name) = &self.service_name {
            resource = resource.with_service_name(name.clone());
        }
        let resource = resource.with_attributes(self.attributes.clone()).build();

        let mut span_exporter = opentelemetry_otlp::SpanExporter::builder().with_tonic();
        let mut metric_exporter = opentelemetry_otlp::MetricExporter::builder().with_tonic();
        if let Some(endpoint) = &self.endpoint {
            span_exporter = span_exporter.with_endpoint(endpoint.clone());
            metric_exporter = metric_exporter.with_endpoint(endpoint.clone());
        }

        let tracer_provider = SdkTracerProvider::builder()
            .with_batch_exporter(span_exporter.build()?)
            .with_resource(resource.clone())
            .build();
        let meter_provider = self
            .meter_provider_builder()
            .with_periodic_exporter(metric_exporter.build()?)
            .with_resource(resource)
            .build();
        Ok((tracer_provider, meter_provider))
    }

    /// The integration over caller-built providers: the bring-your-own-exporter path (a custom
    /// pipeline, an in-memory exporter in tests). [`Otel::start`] installs them for the layers
    /// without building an exporter, touching the process globals or installing a `tracing`
    /// subscriber, and needs no runtime.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::error::Error;
    ///
    /// use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
    /// use opentelemetry_sdk::trace::SdkTracerProvider;
    /// use ruststream::memory::prelude::*;
    /// use ruststream::otel::Otel;
    /// use ruststream::testing::TestApp;
    ///
    /// #[subscriber("orders")]
    /// async fn accept(_order: &String) -> HandlerOutcome {
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// let exporter = InMemoryMetricExporter::default();
    /// let meters = SdkMeterProvider::builder()
    ///     .with_periodic_exporter(exporter.clone())
    ///     .build();
    /// let telemetry = Otel::builder()
    ///     .messaging_system("memory")
    ///     .attach(SdkTracerProvider::default(), meters)
    ///     .start()?;
    /// let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
    ///     .layer(telemetry.consume_layer())
    ///     .with_broker(MemoryBroker::new(), |b| b.include(accept));
    /// let tb = TestApp::start(app).await?;
    /// tb.message(&"o-1".to_owned()).to("orders").publish().await?;
    /// tb.shutdown().await?;
    /// telemetry.shutdown().await?;
    /// assert!(!exporter.get_finished_metrics()?.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn attach(
        self,
        tracer_provider: SdkTracerProvider,
        meter_provider: SdkMeterProvider,
    ) -> Otel {
        self.into_otel(Providers::Attached {
            tracer_provider,
            meter_provider,
        })
    }
}

/// What the layers read per message: the dispatch instruments, set once the integration starts.
#[derive(Default)]
struct Shared {
    /// Written once, by [`Otel::start`]. The layers read it per message, one atomic load, and
    /// record nothing while it is empty.
    instruments: OnceLock<Instruments>,
}

impl Shared {
    /// The dispatch instruments, once the providers are installed.
    fn instruments(&self) -> Option<&Instruments> {
        self.instruments.get()
    }
}

type Observation = Box<dyn FnOnce(&Meter) + Send>;

/// Where [`Otel::start`] takes its providers from.
enum Providers {
    /// Built by the start: OTLP exporters, installed as the process globals.
    Otlp,
    /// Built by the caller and handed to [`OtelBuilder::attach`].
    Attached {
        tracer_provider: SdkTracerProvider,
        meter_provider: SdkMeterProvider,
    },
}

/// The OpenTelemetry integration, configured and not yet started: it hands out the dispatch
/// middleware while the app is built, and [`start`](Self::start) turns it into the
/// [`RunningOtel`] that owns the providers.
///
/// [`OtelBuilder::build`] makes it without I/O, so the app takes its layers before the runtime
/// runs. [`start`](Self::start), called from the app's `on_startup` hook, builds the OTLP
/// exporters and returns the running integration, which the app keeps in its state; its
/// [`shutdown`](RunningOtel::shutdown), from `after_shutdown`, flushes them.
///
/// [`Otel::consume_layer`] and [`Otel::publish_layer`] record the dispatch metrics, labelled per
/// handler (`messaging.destination.name`) and named by the messaging semantic conventions or in
/// the `ruststream.*` namespace. They record once the integration has started; a delivery or a
/// publish before that is not recorded, as with any OpenTelemetry instrument without a
/// provider. Batch handlers bypass the per-message layer, so the batch dispatch records
/// `ruststream.batch.size` through the meter of the first integration the process starts.
///
/// The publish layer records what it wraps: the [`Out`](ruststream_runtime::Out) slots of a router
/// mounted with `include_router` are recorded when the router carries the layer too
/// ([`Router::publish_layer`](ruststream_runtime::Router::publish_layer)), and a layer on both
/// records that router's replies and retry copies twice.
///
/// | Instrument | Kind | What it measures |
/// |---|---|---|
/// | `messaging.client.consumed.messages` | counter | deliveries received |
/// | `messaging.process.duration` | histogram | handler processing time |
/// | `ruststream.messages.processed` | counter, `outcome` attribute | settlements: `ack`, `nack_requeue`, `nack_drop`, `retry_after` |
/// | `ruststream.messages.in_flight` | up-down counter | deliveries inside handlers |
/// | `ruststream.message.queue_time` | histogram | publish-to-handler lag, from the stamped publish-time header |
/// | `ruststream.messages.decode_failures` | counter | payloads the codec rejected |
/// | `ruststream.messages.panics` | counter | handler invocations that panicked |
/// | `messaging.client.sent.messages` | counter, `error.type` on failure | publishes |
/// | `messaging.client.operation.duration` | histogram | the publish operation |
/// | `ruststream.message.payload.size` | histogram | published payload sizes |
/// | `ruststream.batch.size` | histogram | decoded batch sizes handed to batch handlers |
/// | `ruststream.app.state` | observable gauge | the lifecycle state, from [`RunningOtel::observe_health`] |
/// | `ruststream.handler.poll.average` | observable gauge | moving average of a handler's time in one poll, from [`Otel::observe_poll_diagnostics`] |
/// | `ruststream.handler.poll.p99` | observable gauge | its 99th percentile |
/// | `ruststream.handler.poll.samples` | observable counter | polls timed |
///
/// The three `ruststream.handler.poll.*` instruments exist with the `poll-diagnostics` feature.
///
/// # Examples
///
/// ```no_run
/// use ruststream::memory::prelude::*;
/// use ruststream::otel::{Otel, OtelInitError, RunningOtel};
///
/// struct AppState {
///     telemetry: RunningOtel,
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let otel = Otel::builder()
///         .service_name("orders-svc")
///         .otlp_endpoint("http://collector:4317")
///         .messaging_system("memory")
///         .build();
///     RustStream::new(AppInfo::new("orders-svc", "0.1.0"))
///         .layer(otel.consume_layer())
///         .publish_layer(otel.publish_layer())
///         // Inside the runtime, before the brokers connect and the first delivery.
///         .on_startup(async move |()| {
///             let telemetry = otel.start()?;
///             Ok::<_, OtelInitError>(AppState { telemetry })
///         })
///         // After the brokers have shut down: the last spans and points go out.
///         .after_shutdown(async move |state| state.telemetry.shutdown().await)
///         .with_broker(MemoryBroker::new(), |b| b)
/// }
/// ```
pub struct Otel {
    config: OtelBuilder,
    providers: Providers,
    /// Observable instruments registered before the start, built on the meter it installs.
    pending: Vec<Observation>,
    shared: Arc<Shared>,
}

impl fmt::Debug for Otel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Otel").finish_non_exhaustive()
    }
}

impl Otel {
    /// Starts configuring the integration.
    pub fn builder() -> OtelBuilder {
        OtelBuilder::new()
    }

    /// Starts the integration: builds the OTLP exporters, installs the tracer and meter providers
    /// as the OpenTelemetry **globals**, and (unless disabled) installs the `tracing` span
    /// bridge. The layers record from here on, and the returned [`RunningOtel`] owns the
    /// providers until its [`shutdown`](RunningOtel::shutdown) flushes them.
    ///
    /// The OTLP exporter needs a running Tokio runtime, so the app calls this from its
    /// `on_startup` hook and keeps the result in its state (see [`OtelBuilder::build`]).
    /// Installing the globals is what lets business metrics ride the same pipeline with no
    /// plumbing: `opentelemetry::global::meter(..)` reaches the provider this call configured, so
    /// the service builds its own instruments after it, in the same hook. An instrument built
    /// before it stays a no-op.
    ///
    /// An integration made by [`attach`](OtelBuilder::attach) starts on the caller's providers
    /// instead: no exporter is built, and neither the globals nor the `tracing` subscriber are
    /// touched.
    ///
    /// # Errors
    ///
    /// Returns [`OtelInitError::Exporter`] when an OTLP exporter cannot be built, and
    /// [`OtelInitError::TracingInit`] when the span bridge is enabled but a global `tracing`
    /// subscriber is already installed.
    ///
    /// # Panics
    ///
    /// When no Tokio runtime is running on the calling thread and the OTLP exporters are built.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use ruststream::memory::prelude::*;
    /// use ruststream::otel::{Otel, OtelInitError, RunningOtel};
    ///
    /// struct AppState {
    ///     telemetry: RunningOtel,
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let otel = Otel::builder().service_name("orders-svc").build();
    ///     RustStream::new(AppInfo::new("orders-svc", "0.1.0"))
    ///         .layer(otel.consume_layer())
    ///         .on_startup(async move |()| {
    ///             let telemetry = otel.start()?;
    ///             Ok::<_, OtelInitError>(AppState { telemetry })
    ///         })
    ///         .after_shutdown(async move |state| state.telemetry.shutdown().await)
    ///         .with_broker(MemoryBroker::new(), |b| b)
    /// }
    /// ```
    pub fn start(self) -> Result<RunningOtel, OtelInitError> {
        let Self {
            config,
            providers,
            pending,
            shared,
        } = self;
        let (tracer_provider, meter_provider) = match providers {
            Providers::Attached {
                tracer_provider,
                meter_provider,
            } => (tracer_provider, meter_provider),
            Providers::Otlp => {
                let (tracer_provider, meter_provider) = config.otlp_providers()?;
                if config.tracing_bridge {
                    install_bridge(&tracer_provider)?;
                }
                // The global propagator defaults to a no-op: without this, user code propagating
                // through `opentelemetry::global` would silently drop the W3C context.
                global::set_text_map_propagator(TraceContextPropagator::new());
                global::set_tracer_provider(tracer_provider.clone());
                global::set_meter_provider(meter_provider.clone());
                (tracer_provider, meter_provider)
            }
        };

        let meter = meter_provider.meter("ruststream");
        for observation in pending {
            observation(&meter);
        }
        bind_batch_size(&meter);
        // `start` consumes the one handle that can write the cell, so this fills it.
        shared
            .instruments
            .get_or_init(|| Instruments::new(&meter, config.messaging_system.clone()));
        Ok(RunningOtel::new(
            shared,
            meter,
            tracer_provider,
            meter_provider,
            config.stamp_publish_time,
        ))
    }

    /// A consume-side [`Layer`](ruststream_runtime::Layer) recording the per-delivery metrics;
    /// add it with [`RustStream::layer`](ruststream_runtime_tokio::RustStream::layer). Pair it with
    /// [`OpenTelemetry::consume_layer`](crate::otel::propagation::OpenTelemetry::consume_layer) for
    /// the trace-context propagation half. It records once the integration has started.
    #[must_use]
    pub fn consume_layer(&self) -> OtelConsumeLayer {
        consume_layer(&self.shared)
    }

    /// A publish-side middleware recording the per-publish metrics (and stamping the queue-time
    /// header unless disabled); add it with
    /// [`RustStream::publish_layer`](ruststream_runtime_tokio::RustStream::publish_layer), and
    /// with [`Router::publish_layer`](ruststream_runtime::Router::publish_layer) to a router
    /// whose `Out` slots it must see. It
    /// records once the integration has started and stamps the header from the first publish.
    ///
    /// It serves queues with headers and without: every publish is recorded, and the header goes
    /// only where the destination keeps headers.
    #[must_use]
    pub fn publish_layer(&self) -> OtelPublishLayer {
        publish_layer(&self.shared, self.config.stamp_publish_time)
    }

    /// Registers the poll-time diagnostics of `diagnostics` as observable instruments, labelled
    /// per subscription (`messaging.destination.name`) and read from the reports at every
    /// collection: `ruststream.handler.poll.average` and `ruststream.handler.poll.p99` (gauges,
    /// seconds) and `ruststream.handler.poll.samples` (a counter of the polls timed). They are
    /// reported from the start on.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use ruststream::otel::{Otel, OtelInitError, RunningOtel};
    /// use ruststream::runtime::{App, AppInfo, PollDiagnostics, RustStream};
    ///
    /// struct AppState {
    ///     telemetry: RunningOtel,
    /// }
    ///
    /// fn app() -> impl App {
    ///     let mut otel = Otel::builder().build();
    ///     let diagnostics = PollDiagnostics::new();
    ///     otel.observe_poll_diagnostics(&diagnostics);
    ///     RustStream::new(AppInfo::new("svc", "0.1.0"))
    ///         .layer(otel.consume_layer())
    ///         .poll_diagnostics(diagnostics)
    ///         .on_startup(async move |()| {
    ///             let telemetry = otel.start()?;
    ///             Ok::<_, OtelInitError>(AppState { telemetry })
    ///         })
    ///         .after_shutdown(async move |state| state.telemetry.shutdown().await)
    /// }
    /// ```
    #[cfg(feature = "poll-diagnostics")]
    pub fn observe_poll_diagnostics(&mut self, diagnostics: &PollDiagnostics) {
        let diagnostics = diagnostics.clone();
        self.pending.push(Box::new(move |meter| {
            register_poll_diagnostics(meter, &diagnostics);
        }));
    }
}

/// Installs the `tracing` span bridge over `tracer_provider` as the global subscriber.
#[cfg(not(feature = "logging"))]
fn install_bridge(tracer_provider: &SdkTracerProvider) -> Result<(), OtelInitError> {
    tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer("ruststream")))
        .try_init()
        .map_err(|err| OtelInitError::TracingInit(err.into()))
}

/// Installs the `tracing` span bridge over `tracer_provider` into the subscriber it shares with
/// the console logger, which may already be in place.
#[cfg(feature = "logging")]
fn install_bridge(tracer_provider: &SdkTracerProvider) -> Result<(), OtelInitError> {
    subscriber::join_bridge(tracer_provider.tracer("ruststream"))
        .map_err(|err| OtelInitError::TracingInit(err.into()))
}

/// The consume layer over `shared`, for either form of the integration.
fn consume_layer(shared: &Arc<Shared>) -> OtelConsumeLayer {
    OtelConsumeLayer {
        shared: Arc::clone(shared),
    }
}

/// The publish layer over `shared`, for either form of the integration.
fn publish_layer(shared: &Arc<Shared>, stamp_publish_time: bool) -> OtelPublishLayer {
    OtelPublishLayer {
        shared: Arc::clone(shared),
        stamp_publish_time,
    }
}

/// The `ruststream.app.state` gauge of [`RunningOtel::observe_health`], built on `meter`.
fn register_health(meter: &Meter, probe: HealthProbe) {
    let _gauge = meter
        .u64_observable_gauge("ruststream.app.state")
        .with_description("The service lifecycle state, 0/1 per state attribute.")
        .with_callback(move |observer| {
            let current = probe.state();
            let flags = [
                ("running", current.is_running()),
                (
                    "shutting_down",
                    matches!(current, HealthState::ShuttingDown),
                ),
                ("stopped", matches!(current, HealthState::Stopped)),
                ("failed", matches!(current, HealthState::Failed { .. })),
            ];
            for (name, active) in flags {
                observer.observe(u64::from(active), &[KeyValue::new("state", name)]);
            }
        })
        .build();
}

/// The poll-time instruments of [`Otel::observe_poll_diagnostics`], built on `meter`.
#[cfg(feature = "poll-diagnostics")]
fn register_poll_diagnostics(meter: &Meter, diagnostics: &PollDiagnostics) {
    let attrs = |subscription: &str| {
        [KeyValue::new(
            "messaging.destination.name",
            subscription.to_owned(),
        )]
    };
    let reports = diagnostics.clone();
    let _average = meter
        .f64_observable_gauge("ruststream.handler.poll.average")
        .with_unit("s")
        .with_description("Moving average of the time a handler spent in one poll.")
        .with_callback(move |observer| {
            for report in reports.reports() {
                observer.observe(
                    report.average().as_secs_f64(),
                    &attrs(report.subscription()),
                );
            }
        })
        .build();
    let reports = diagnostics.clone();
    let _p99 = meter
        .f64_observable_gauge("ruststream.handler.poll.p99")
        .with_unit("s")
        .with_description("99th percentile of the time a handler spent in one sampled poll.")
        .with_callback(move |observer| {
            for report in reports.reports() {
                observer.observe(report.p99().as_secs_f64(), &attrs(report.subscription()));
            }
        })
        .build();
    let reports = diagnostics.clone();
    let _samples = meter
        .u64_observable_counter("ruststream.handler.poll.samples")
        .with_description("Handler polls timed by the poll-time diagnostics.")
        .with_callback(move |observer| {
            for report in reports.reports() {
                observer.observe(report.samples(), &attrs(report.subscription()));
            }
        })
        .build();
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::process::Command;

    use super::*;

    #[test]
    fn an_endpoint_without_a_scheme_fails_at_init_without_tls() {
        // `OTEL_EXPORTER_OTLP_INSECURE=true` in the environment turns a schemeless endpoint into a
        // plaintext one. The crate forbids the unsafe in-process `set_var`, so the test runs itself
        // again in a child process with every `OTEL_*` variable removed.
        const CLEAN_ENV: &str = "RUSTSTREAM_TEST_OTEL_CLEAN_ENV";
        if env::var_os(CLEAN_ENV).is_none() {
            let path = module_path!().split_once("::").map_or("", |(_, path)| path);
            let name = format!("{path}::an_endpoint_without_a_scheme_fails_at_init_without_tls");
            let mut child = Command::new(env::current_exe().expect("test binary path"));
            child.args([name.as_str(), "--exact"]).env(CLEAN_ENV, "1");
            for (key, _) in env::vars_os() {
                if key.to_str().is_some_and(|key| key.starts_with("OTEL_")) {
                    child.env_remove(key);
                }
            }
            let output = child.output().expect("child test process");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("test result: ok. 1 passed"),
                "{stdout}{}",
                String::from_utf8_lossy(&output.stderr),
            );
            return;
        }

        // The exporter reads a schemeless endpoint as `https://`, and the crate enables no TLS
        // feature, so the misconfiguration surfaces at startup instead of in every export.
        let err = Otel::builder()
            .otlp_endpoint("collector:4317")
            .tracing_bridge(false)
            .init()
            .expect_err("a schemeless endpoint must not build a plaintext exporter");
        assert!(matches!(err, OtelInitError::Exporter(_)), "{err:?}");
    }
}
