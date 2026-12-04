//! The started integration: the providers, the layers over them, and the final flush.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use opentelemetry::metrics::Meter;
use opentelemetry_sdk::error::OTelSdkError;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tokio::task;

#[cfg(feature = "poll-diagnostics")]
use ruststream_runtime::PollDiagnostics;
use ruststream_runtime_tokio::HealthProbe;

#[cfg(feature = "poll-diagnostics")]
use super::register_poll_diagnostics;
use super::{
    OtelConsumeLayer, OtelPublishLayer, Shared, consume_layer, publish_layer, register_health,
};

/// The started OpenTelemetry integration, made by [`Otel::start`](super::Otel::start): it owns
/// the tracer and meter providers, and its [`shutdown`](Self::shutdown) flushes them.
///
/// The app keeps it in its state from `on_startup` and calls `shutdown` from `after_shutdown`,
/// once the brokers have shut down.
///
/// Dropping it without `shutdown` neither waits nor exports on the dropping thread: it hands the
/// providers to a thread of its own. Where this was their last handle (an integration over
/// [`attach`](super::OtelBuilder::attach)ed providers, or one whose globals a later start
/// replaced), the SDK flushes them there, and what that flush has not sent when the process
/// exits is lost. Where the globals still hold them, they keep exporting on their schedule.
///
/// # Examples
///
/// ```no_run
/// use opentelemetry::global;
/// use opentelemetry::metrics::Counter;
/// use ruststream::memory::prelude::*;
/// use ruststream::otel::{Otel, OtelInitError, RunningOtel};
///
/// #[derive(FromRef)]
/// struct AppState {
///     // Read by the shutdown hook, not by a handler.
///     #[from_ref(skip)]
///     telemetry: RunningOtel,
///     accepted: Counter<u64>,
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let otel = Otel::builder().service_name("orders-svc").build();
///     RustStream::new(AppInfo::new("orders-svc", "0.1.0"))
///         .layer(otel.consume_layer())
///         .on_startup(async move |()| {
///             let telemetry = otel.start()?;
///             let accepted = global::meter("orders").u64_counter("orders_accepted").build();
///             Ok::<_, OtelInitError>(AppState { telemetry, accepted })
///         })
///         .after_shutdown(async move |state| state.telemetry.shutdown().await)
///         .with_broker(MemoryBroker::new(), |b| b)
/// }
/// ```
pub struct RunningOtel {
    shared: Arc<Shared>,
    meter: Meter,
    stamp_publish_time: bool,
    /// Taken only by `drop`, which hands them to a thread of their own.
    providers: Option<Providers>,
    /// Set once `shutdown` has run: the SDK then releases the providers without a flush.
    flushed: AtomicBool,
}

/// The two providers, cloned into the flush and moved out by `drop`.
#[derive(Clone)]
struct Providers {
    tracer: SdkTracerProvider,
    meter: SdkMeterProvider,
}

impl fmt::Debug for RunningOtel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningOtel").finish_non_exhaustive()
    }
}

impl RunningOtel {
    pub(super) fn new(
        shared: Arc<Shared>,
        meter: Meter,
        tracer_provider: SdkTracerProvider,
        meter_provider: SdkMeterProvider,
        stamp_publish_time: bool,
    ) -> Self {
        Self {
            shared,
            meter,
            stamp_publish_time,
            providers: Some(Providers {
                tracer: tracer_provider,
                meter: meter_provider,
            }),
            flushed: AtomicBool::new(false),
        }
    }

    /// The consume layer of [`Otel::consume_layer`](super::Otel::consume_layer), for an app
    /// built after the start ([`OtelBuilder::init`](super::OtelBuilder::init)); it records at
    /// once.
    #[must_use]
    pub fn consume_layer(&self) -> OtelConsumeLayer {
        consume_layer(&self.shared)
    }

    /// The publish layer of [`Otel::publish_layer`](super::Otel::publish_layer), for an app
    /// built after the start; it records at once.
    #[must_use]
    pub fn publish_layer(&self) -> OtelPublishLayer {
        publish_layer(&self.shared, self.stamp_publish_time)
    }

    /// Registers the `ruststream.app.state` gauge over a [`HealthProbe`] of the running app:
    /// each lifecycle state is reported as 0/1 under a `state` attribute, so dashboards see
    /// startup, running, and failure alongside the traffic metrics.
    pub fn observe_health(&self, probe: HealthProbe) {
        register_health(&self.meter, probe);
    }

    /// The poll-time instruments of
    /// [`Otel::observe_poll_diagnostics`](super::Otel::observe_poll_diagnostics), reported from
    /// now on.
    #[cfg(feature = "poll-diagnostics")]
    pub fn observe_poll_diagnostics(&self, diagnostics: &PollDiagnostics) {
        register_poll_diagnostics(&self.meter, diagnostics);
    }

    /// Flushes and shuts the providers down, so the last spans and metric points reach the
    /// collector. The app calls it from its `after_shutdown` hook.
    ///
    /// The flush runs on Tokio's blocking pool: the SDK blocks its caller until the exporters
    /// answer, and the OTLP exporter needs the runtime free to send, a current-thread runtime
    /// included. Both providers are flushed even when one fails. A second call finds them shut
    /// down and returns the SDK's error.
    ///
    /// # Errors
    ///
    /// Returns the SDK error when a provider fails to flush or shut down; the tracer's comes
    /// first.
    ///
    /// # Panics
    ///
    /// When called outside a Tokio runtime.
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
    pub async fn shutdown(&self) -> Result<(), OTelSdkError> {
        let Some(providers) = self.providers.clone() else {
            // `drop` alone takes them, and nothing calls a method on a value being dropped.
            unreachable!("the providers are held until the integration drops");
        };
        let flushed = task::spawn_blocking(move || {
            // A span-flush error must not discard the buffered metric points.
            let traces = providers.tracer.shutdown();
            let metrics = providers.meter.shutdown();
            traces.and(metrics)
        })
        .await
        .unwrap_or_else(|join| Err(OTelSdkError::InternalFailure(join.to_string())));
        self.flushed.store(true, Ordering::Release);
        flushed
    }
}

impl Drop for RunningOtel {
    fn drop(&mut self) {
        if *self.flushed.get_mut() {
            return;
        }
        // The SDK flushes a provider when its last handle drops and blocks until the exporters
        // answer; an OTLP export may need the very runtime thread this drop runs on. Off this
        // thread, the drop never waits, and a flush the process outlives still goes out.
        if let Some(providers) = self.providers.take() {
            // A thread that cannot be spawned drops the providers here, the one way left.
            let _ = thread::Builder::new()
                .name("ruststream-otel-drop".to_owned())
                .spawn(move || drop(providers));
        }
    }
}
