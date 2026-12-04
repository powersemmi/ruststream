//! The process's `tracing` subscriber when both the console logger and the OpenTelemetry span
//! bridge are compiled in: whichever is installed first sets up a registry that holds both, and
//! the other joins it, in either order.
//!
//! The bridge sits in the registry from the start, behind a per-layer filter that lets spans
//! through once [`Otel::start`](crate::otel::Otel::start) has bound its tracer: one atomic load
//! per span or event, and nothing more before that. The console logger is a [`reload`] slot, so
//! a span or an event takes one uncontended read lock for it. With either feature off, the
//! logger and the bridge install their own subscribers and none of this is compiled.

use std::io::{self, Stderr};
use std::sync::OnceLock;

use opentelemetry::Context;
use opentelemetry::trace::{SpanBuilder, Tracer};
use opentelemetry_sdk::trace::{SdkTracer, Span};
use thiserror::Error;
use tracing::Metadata;
use tracing::subscriber::Interest;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::filter::Filtered;
use tracing_subscriber::fmt::format::DefaultFields;
use tracing_subscriber::layer::{self, Layered, SubscriberExt as _};
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer as _, Registry, fmt, reload};

use crate::logging::ColorFormatter;

/// The tracer the bridge records through, bound once, by the first start in the process.
static TRACER: OnceLock<SdkTracer> = OnceLock::new();

/// The bridge's tracer, read from [`TRACER`] per span.
#[derive(Debug, Clone, Copy)]
struct BoundTracer;

impl Tracer for BoundTracer {
    type Span = Span;

    fn build_with_context(&self, builder: SpanBuilder, parent_cx: &Context) -> Span {
        // The bridge sees a span only once `Bound` let it through, and the tracer stays bound.
        TRACER
            .get()
            .expect("the bridge records only once its tracer is bound")
            .build_with_context(builder, parent_cx)
    }
}

/// Lets spans and events through to the bridge once its tracer is bound.
#[derive(Debug, Clone, Copy)]
struct Bound;

impl<Below> layer::Filter<Below> for Bound {
    fn enabled(&self, _: &Metadata<'_>, _: &layer::Context<'_, Below>) -> bool {
        TRACER.get().is_some()
    }

    fn callsite_enabled(&self, _: &'static Metadata<'static>) -> Interest {
        // The answer changes once, at the start, so no callsite caches it.
        Interest::sometimes()
    }
}

type Bridge = Filtered<OpenTelemetryLayer<Registry, BoundTracer>, Bound, Registry>;

/// The registry with the bridge: what the console layer sits on.
type Base = Layered<Bridge, Registry>;

/// The console logger of [`Logging::try_init`](crate::logging::Logging::try_init): its filter
/// applies to the whole subscriber, the bridge included, as a filter of a one-layer logger does.
type Console =
    Layered<fmt::Layer<Base, DefaultFields, ColorFormatter, fn() -> Stderr>, EnvFilter, Base>;

/// Why a layer could not join the shared subscriber.
#[derive(Debug, Error)]
pub(crate) enum JoinError {
    /// A subscriber this crate did not install is the global one.
    #[error("a tracing subscriber is already installed")]
    Foreign,
    /// A layer of this kind is already installed; it is never replaced.
    #[error("a {0} is already installed")]
    Taken(&'static str),
}

/// The console slot of the shared subscriber, installed by the first caller; `None` when a
/// foreign subscriber was in place then, which stays so for the life of the process.
static CONSOLE: OnceLock<Option<reload::Handle<Option<Console>, Base>>> = OnceLock::new();

fn console_slot() -> Result<&'static reload::Handle<Option<Console>, Base>, JoinError> {
    CONSOLE
        .get_or_init(|| {
            let bridge = tracing_opentelemetry::layer()
                .with_tracer(BoundTracer)
                .with_filter(Bound);
            let (console, handle) = reload::Layer::new(None);
            tracing_subscriber::registry()
                .with(bridge)
                .with(console)
                .try_init()
                .ok()
                .map(|()| handle)
        })
        .as_ref()
        .ok_or(JoinError::Foreign)
}

/// Binds the span bridge to `tracer`, installing the shared subscriber if the logger has not.
pub(crate) fn join_bridge(tracer: SdkTracer) -> Result<(), JoinError> {
    console_slot()?;
    TRACER
        .set(tracer)
        .map_err(|_| JoinError::Taken("span bridge"))
}

/// Installs the console logger, `filter` over `format` on stderr, into the shared subscriber.
pub(crate) fn join_console(filter: EnvFilter, format: ColorFormatter) -> Result<(), JoinError> {
    let stderr: fn() -> Stderr = io::stderr;
    let console: Console = filter.and_then(fmt::layer().with_writer(stderr).event_format(format));
    let mut console = Some(console);
    // The global subscriber lives as long as the process, so the handle always reaches it.
    let _ = console_slot()?.modify(|slot| {
        if slot.is_none() {
            *slot = console.take();
        }
    });
    console.map_or(Ok(()), |_| Err(JoinError::Taken("console logger")))
}
