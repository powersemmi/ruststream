//! The `tracing` subscriber a service installs at startup.
//!
//! Re-exported as [`ruststream::logging`](https://docs.rs/ruststream/latest/ruststream/logging/).

use std::fmt::Write as _;
use std::io;
use std::io::IsTerminal as _;
use std::{error, fmt};

use thiserror::Error;
use tracing::field::{Field, Visit};
use tracing::{Event, Level};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::{Directive, ParseError};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime as _, SystemTime};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;
#[cfg(not(feature = "otel"))]
use tracing_subscriber::util::SubscriberInitExt as _;

#[cfg(feature = "otel")]
use crate::subscriber;

/// Errors returned while installing the logger.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum LoggingInitError {
    /// The default filter directive could not be parsed.
    #[error("invalid log filter directive: {0}")]
    Filter(#[from] ParseError),
    /// A global [`tracing`] subscriber was already installed by this or another crate.
    #[error("a tracing subscriber is already installed")]
    AlreadyInitialized(#[source] Box<dyn error::Error + Send + Sync + 'static>),
}

/// Builder for RustStream's colored console logger.
///
/// The defaults match [`init`]: filter `info` (overridable per-target via `RUST_LOG`), colors auto-
/// detected from the terminal, and event targets shown. Every setter returns `self`, so calls
/// chain into a final [`try_init`](Self::try_init).
///
/// # Examples
///
/// ```no_run
/// use ruststream::logging::Logging;
///
/// Logging::new().with_ansi(true).try_init()?;
/// # Ok::<(), ruststream::logging::LoggingInitError>(())
/// ```
#[derive(Debug, Clone)]
pub struct Logging {
    default_filter: String,
    ansi: Option<bool>,
    target: bool,
}

impl Default for Logging {
    fn default() -> Self {
        Self {
            default_filter: "info".to_owned(),
            ansi: None,
            target: true,
        }
    }
}

impl Logging {
    /// Creates a logger configuration with the default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the fallback filter used when `RUST_LOG` is unset or empty.
    ///
    /// Accepts the [`tracing_subscriber` directive syntax](EnvFilter), e.g. `"info"`,
    /// `"warn,ruststream=debug"`. Parsing is deferred to [`try_init`](Self::try_init), so an invalid
    /// directive surfaces there as [`LoggingInitError::Filter`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use ruststream::logging::Logging;
    ///
    /// Logging::new()
    ///     .with_default_filter("ruststream=debug,info")
    ///     .with_target(false)
    ///     .try_init()?;
    /// # Ok::<(), ruststream::logging::LoggingInitError>(())
    /// ```
    #[must_use]
    pub fn with_default_filter(mut self, filter: impl Into<String>) -> Self {
        self.default_filter = filter.into();
        self
    }

    /// Forces ANSI colors on or off.
    ///
    /// By default colors are enabled only when stderr is a terminal; set this to override that
    /// detection (e.g. force colors when piping into a pager that understands them).
    #[must_use]
    pub const fn with_ansi(mut self, ansi: bool) -> Self {
        self.ansi = Some(ansi);
        self
    }

    /// Controls whether each event's target (its module path) is printed. Defaults to `true`.
    #[must_use]
    pub const fn with_target(mut self, target: bool) -> Self {
        self.target = target;
        self
    }

    /// Installs the configured logger as the global [`tracing`] subscriber.
    ///
    /// Reads the filter from `RUST_LOG`, falling back to the configured default filter. Logs are
    /// written to stderr with colored levels.
    ///
    /// # Errors
    ///
    /// Returns [`LoggingInitError::Filter`] if the default filter directive is invalid, or
    /// [`LoggingInitError::AlreadyInitialized`] if a global subscriber is already in place (this
    /// function never replaces an existing one).
    pub fn try_init(self) -> Result<(), LoggingInitError> {
        let directive: Directive = self.default_filter.parse()?;
        let filter = EnvFilter::builder()
            .with_default_directive(directive)
            .with_env_var("RUST_LOG")
            .from_env_lossy();
        let ansi = self.ansi.unwrap_or_else(|| io::stderr().is_terminal());
        let format = ColorFormatter {
            ansi,
            target: self.target,
        };

        // With the span bridge compiled in, the logger shares the subscriber with it.
        #[cfg(feature = "otel")]
        {
            subscriber::join_console(filter, format)
                .map_err(|err| LoggingInitError::AlreadyInitialized(err.into()))
        }
        #[cfg(not(feature = "otel"))]
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(io::stderr)
            .event_format(format)
            .finish()
            .try_init()
            .map_err(|err| LoggingInitError::AlreadyInitialized(err.into()))
    }
}

/// Installs the default colored console logger.
///
/// Convenience for [`Logging::new().try_init()`](Logging::try_init): filter `info` (overridable via
/// `RUST_LOG`), terminal-detected colors, targets shown. Call this once, early in `main`.
///
/// # Errors
///
/// See [`Logging::try_init`].
///
/// # Examples
///
/// ```no_run
/// ruststream::logging::init()?;
/// tracing::warn!(retries = 3, "broker reconnecting");
/// # Ok::<(), ruststream::logging::LoggingInitError>(())
/// ```
pub fn init() -> Result<(), LoggingInitError> {
    Logging::new().try_init()
}

/// A compact, colorful event formatter: dim timestamp, a bold colored level badge, a dim cyan
/// target, and the message (tinted for warnings and errors so they stand out).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ColorFormatter {
    ansi: bool,
    target: bool,
}

impl ColorFormatter {
    fn paint(self, w: &mut Writer<'_>, codes: &str, text: &str) -> fmt::Result {
        if self.ansi {
            write!(w, "\x1b[{codes}m{text}\x1b[0m")
        } else {
            write!(w, "{text}")
        }
    }
}

impl<S, N> FormatEvent<S, N> for ColorFormatter
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        let level = *meta.level();

        if self.ansi {
            write!(writer, "\x1b[2m")?;
            SystemTime.format_time(&mut writer)?;
            write!(writer, "\x1b[0m ")?;
        } else {
            SystemTime.format_time(&mut writer)?;
            write!(writer, " ")?;
        }

        let color = level_color(level);
        self.paint(
            &mut writer,
            &format!("1;{color}"),
            &format!("{:>5}", meta.level()),
        )?;
        write!(writer, " ")?;

        if self.target {
            self.paint(&mut writer, "2;36", meta.target())?;
            write!(writer, " ")?;
        }

        let mut visitor = EventVisitor::default();
        event.record(&mut visitor);

        if matches!(level, Level::WARN | Level::ERROR) {
            self.paint(&mut writer, color, visitor.message.trim_end())?;
        } else {
            write!(writer, "{}", visitor.message.trim_end())?;
        }
        if !visitor.fields.is_empty() {
            self.paint(&mut writer, "2", &visitor.fields)?;
        }
        writeln!(writer)
    }
}

const fn level_color(level: Level) -> &'static str {
    match level {
        Level::ERROR => "31",
        Level::WARN => "33",
        Level::INFO => "32",
        Level::DEBUG => "34",
        Level::TRACE => "35",
    }
}

/// Splits an event's fields into the `message` (rendered first) and the remaining `key=value`
/// pairs (rendered dimmed after it).
#[derive(Debug, Default)]
struct EventVisitor {
    message: String,
    fields: String,
}

impl Visit for EventVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.fields, " {}={value:?}", field.name());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::io;
    use std::process::Command;
    use std::sync::{Arc, Mutex};

    use tracing::subscriber;
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::fmt::MakeWriter;

    use super::{ColorFormatter, Logging, LoggingInitError, init};

    /// A `MakeWriter` that appends every formatted event to a shared buffer, so a test can read
    /// back what `ColorFormatter` rendered.
    #[derive(Clone)]
    struct BufWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for BufWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .map_err(|_| io::Error::other("log buffer mutex poisoned"))?
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for BufWriter {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Renders one event at every level through `ColorFormatter` and returns the captured output.
    // The score is the expansion of five `tracing` event macros, one per level, which is the
    // fixture itself; the body has no branching of its own.
    #[allow(clippy::cognitive_complexity)]
    fn render(ansi: bool, target: bool) -> String {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::new("trace"))
            .with_writer(BufWriter(buf.clone()))
            .event_format(ColorFormatter { ansi, target })
            .finish();
        subscriber::with_default(subscriber, || {
            tracing::error!(code = 500, "boom");
            tracing::warn!("careful");
            tracing::info!(answer = 42, "hello");
            tracing::debug!("trace details");
            tracing::trace!("noisy");
        });
        let bytes = buf.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn colored_formatter_renders_levels_message_and_fields() {
        let out = render(true, true);
        // Every level badge is present (exercises level_color end to end).
        for level in ["ERROR", "WARN", "INFO", "DEBUG", "TRACE"] {
            assert!(out.contains(level), "missing {level} in: {out:?}");
        }
        // ANSI escapes are emitted, the message renders, and non-message fields are appended.
        assert!(out.contains("\x1b["));
        assert!(out.contains("hello"));
        assert!(out.contains("answer=42"));
        assert!(out.contains("code=500"));
        // The dim cyan target (this module path) is shown.
        assert!(out.contains(module_path!()));
    }

    #[test]
    fn plain_formatter_drops_ansi_and_target() {
        let out = render(false, false);
        assert!(out.contains("careful"));
        assert!(out.contains("INFO"));
        // No ANSI escapes and no target column when both are off.
        assert!(!out.contains("\x1b["));
        assert!(!out.contains(module_path!()));
    }

    #[test]
    fn the_filter_color_and_target_settings_reach_the_output() {
        // The subscriber slot is process-wide, so the logger is installed in a process of its own.
        const CHILD: &str = "RUSTSTREAM_TEST_LOGGING_CHILD";
        if env::var_os(CHILD).is_some() {
            Logging::new()
                .with_default_filter("warn")
                .with_ansi(true)
                .with_target(false)
                .try_init()
                .expect("the child process installs the first subscriber");
            tracing::warn!("logged at the filter level");
            tracing::info!("logged below the filter level");
            return;
        }

        let path = module_path!().split_once("::").map_or("", |(_, path)| path);
        let name = format!("{path}::the_filter_color_and_target_settings_reach_the_output");
        let output = Command::new(env::current_exe().expect("test binary path"))
            .args([name.as_str(), "--exact"])
            .env(CHILD, "1")
            .env_remove("RUST_LOG")
            .output()
            .expect("child test process");
        let logged = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{logged}");
        assert!(logged.contains("logged at the filter level"), "{logged}");
        assert!(
            !logged.contains("logged below the filter level"),
            "{logged}"
        );
        assert!(logged.contains("\x1b["), "{logged}");
        assert!(!logged.contains(module_path!()), "{logged}");
    }

    /// The subscriber slot is process-wide and can be filled only once, so this asserts the
    /// contract that holds whichever call wins the race with another test in this binary: the
    /// logger installs, and an already-installed subscriber is never replaced.
    #[test]
    fn init_installs_the_logger_and_never_replaces_one() {
        let first = init();
        let second = Logging::new().with_default_filter("warn").try_init();
        assert!(
            matches!(second, Err(LoggingInitError::AlreadyInitialized(_))),
            "a second install must be refused, got: {second:?}",
        );
        if let Err(err) = first {
            assert!(
                matches!(err, LoggingInitError::AlreadyInitialized(_)),
                "got: {err:?}",
            );
        }
    }

    #[test]
    fn invalid_default_filter_is_rejected_at_init() {
        let err = Logging::new()
            .with_default_filter("=:not a directive:=")
            .try_init();
        assert!(
            matches!(err, Err(LoggingInitError::Filter(_))),
            "got: {err:?}"
        );
    }
}
