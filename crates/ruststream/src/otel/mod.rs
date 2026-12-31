//! OpenTelemetry integration (`otel` feature): W3C trace-context propagation, OTLP export, and
//! per-handler dispatch metrics.
//!
//! Every public item is re-exported here; the two submodules organize the source, not the API.
//!
//! - [Observability][observability]: logs, metrics and traces of a running service, and the
//!   feature behind each.
//! - [Propagation][propagation]: [`OpenTelemetry::consume_layer`] opens a span per delivery and
//!   [`OpenTelemetry::propagation`] carries its trace context onto the replies; no SDK setup.
//! - [Export][export]: [`Otel::builder`] configures the OTLP export while the app is built,
//!   [`Otel::start`] installs the exporters and the `tracing` bridge inside the runtime and
//!   returns the [`RunningOtel`] whose [`shutdown`](RunningOtel::shutdown) flushes them, and
//!   [`Otel::consume_layer`] and [`Otel::publish_layer`] record the [dispatch metrics][metrics].
//! - [Your own telemetry][own]: the service's instruments, subscriber and exporters.
//!
//! [observability]: https://powersemmi.github.io/ruststream/latest/components/observability/
//! [propagation]: https://powersemmi.github.io/ruststream/latest/components/observability/otel-propagation/
//! [export]: https://powersemmi.github.io/ruststream/latest/components/observability/otel-export/
//! [metrics]: https://powersemmi.github.io/ruststream/latest/components/observability/otel-export/dispatch-metrics/
//! [own]: https://powersemmi.github.io/ruststream/latest/components/observability/otel-export/own-telemetry/

#[doc(inline)]
pub use ruststream_observability::otel::*;
