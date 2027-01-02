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
        // Parsed before `RUST_LOG` is read, so an invalid default is refused either way.
        let default = parse_default_filter(&self.default_filter)?;
        let env = EnvFilter::builder()
            .with_env_var("RUST_LOG")
            .from_env_lossy();
        // `RUST_LOG` replaces the default whole, unless no directive of it survived parsing.
        let filter = if env.to_string().is_empty() {
            default
        } else {
            env
        };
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

/// Parses a comma-separated list of directives, refusing an invalid one and an empty list.
fn parse_default_filter(filter: &str) -> Result<EnvFilter, ParseError> {
    // `Builder::parse` splits at every comma, so a directive that holds one is parsed on its own.
    // The others go through the builder: it also applies a directive of bare field names to the
    // events inside a matching span, which `add_directive` does not.
    let (with_comma, plain): (Vec<&str>, Vec<&str>) = split_directives(filter)
        .into_iter()
        .map(str::trim)
        .partition(|directive| directive.contains(','));
    let mut parsed = EnvFilter::builder().parse(plain.join(","))?;
    for directive in with_comma {
        parsed = parsed.add_directive(directive.parse()?);
    }
    // A filter without directives prints as nothing and would silence the service. Only the
    // parser can make a `ParseError`, and it refuses the empty directive.
    if parsed.to_string().is_empty() {
        "".parse::<Directive>()?;
    }
    Ok(parsed)
}

/// Splits a filter at the commas between directives, leaving those inside `[span{fields}]`.
fn split_directives(filter: &str) -> Vec<&str> {
    enum Part {
        Outside,
        Span,
        Fields,
    }

    let mut part = Part::Outside;
    filter
        .split(|c| {
            part = match (&part, c) {
                (Part::Outside, ',') => return true,
                (Part::Outside, '[') | (Part::Fields, '}') => Part::Span,
                (Part::Span, '{') => Part::Fields,
                (Part::Span, ']') => Part::Outside,
                // A field value is a pattern, so brackets and braces in it open nothing.
                _ => return false,
            };
            false
        })
        .collect()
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

    use super::{ColorFormatter, Logging, LoggingInitError, init, parse_default_filter};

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

    /// The default the filter-precedence tests install.
    const DEFAULT_FILTER: &str = "ruststream=debug,info";

    fn log_ruststream_probes() {
        tracing::debug!(target: "ruststream", "ruststream at debug");
        tracing::trace!(target: "ruststream", "ruststream at trace");
    }

    fn log_orders_probes() {
        tracing::info!(target: "orders", "orders at info");
        tracing::debug!(target: "orders", "orders at debug");
    }

    /// Re-runs `test` in a child process with `RUST_LOG` set to `rust_log`, and returns the probes
    /// that reached its stderr. In the child itself it installs the logger, logs every probe and
    /// returns `None`.
    fn probes_logged(test: &str, rust_log: Option<&str>) -> Option<Vec<&'static str>> {
        const CHILD: &str = "RUSTSTREAM_TEST_DEFAULT_FILTER_CHILD";
        if env::var_os(CHILD).is_some() {
            Logging::new()
                .with_default_filter(DEFAULT_FILTER)
                .with_ansi(false)
                .try_init()
                .expect("the child process installs the first subscriber");
            log_ruststream_probes();
            log_orders_probes();
            return None;
        }

        let path = module_path!().split_once("::").map_or("", |(_, path)| path);
        let name = format!("{path}::{test}");
        let mut command = Command::new(env::current_exe().expect("test binary path"));
        command
            .args([name.as_str(), "--exact"])
            .env(CHILD, "1")
            .env_remove("RUST_LOG");
        if let Some(value) = rust_log {
            command.env("RUST_LOG", value);
        }
        let output = command.output().expect("child test process");
        let logged = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{logged}");
        Some(
            [
                "ruststream at debug",
                "ruststream at trace",
                "orders at info",
                "orders at debug",
            ]
            .into_iter()
            .filter(|probe| logged.contains(probe))
            .collect(),
        )
    }

    #[test]
    fn the_default_filter_applies_without_rust_log() {
        let test = "the_default_filter_applies_without_rust_log";
        if let Some(logged) = probes_logged(test, None) {
            assert_eq!(logged, ["ruststream at debug", "orders at info"]);
        }
    }

    #[test]
    fn the_default_filter_applies_to_an_empty_rust_log() {
        let test = "the_default_filter_applies_to_an_empty_rust_log";
        if let Some(logged) = probes_logged(test, Some("")) {
            assert_eq!(logged, ["ruststream at debug", "orders at info"]);
        }
    }

    #[test]
    fn rust_log_replaces_the_default_filter_whole() {
        let test = "rust_log_replaces_the_default_filter_whole";
        if let Some(logged) = probes_logged(test, Some("orders=debug")) {
            assert_eq!(logged, ["orders at info", "orders at debug"]);
        }
    }

    #[test]
    fn the_default_filter_applies_when_rust_log_holds_no_valid_directive() {
        let test = "the_default_filter_applies_when_rust_log_holds_no_valid_directive";
        if let Some(logged) = probes_logged(test, Some("=:bad:=")) {
            assert_eq!(logged, ["ruststream at debug", "orders at info"]);
        }
    }

    #[test]
    fn rust_log_keeps_its_valid_directives_beside_an_invalid_one() {
        let test = "rust_log_keeps_its_valid_directives_beside_an_invalid_one";
        if let Some(logged) = probes_logged(test, Some("=:bad:=,orders=debug")) {
            assert_eq!(logged, ["orders at info", "orders at debug"]);
        }
    }

    #[test]
    fn a_default_filter_without_a_valid_directive_list_is_rejected_at_init() {
        for default in ["", ",", "info,=:bad:="] {
            let err = Logging::new().with_default_filter(default).try_init();
            assert!(
                matches!(err, Err(LoggingInitError::Filter(_))),
                "{default:?} got: {err:?}"
            );
        }
    }

    #[test]
    fn a_default_directive_with_several_fields_is_one_directive() {
        let request = "orders[request{tenant=acme,region=us}]=debug";
        for (default, directives) in [
            (request.to_owned(), vec![request]),
            (format!("info,{request}"), vec!["info", request]),
            (format!("{request}, warn"), vec!["warn", request]),
            (
                "orders[request{id=[a-z]+,region=us}]=debug,info".to_owned(),
                vec!["info", "orders[request{id=[a-z]+,region=us}]=debug"],
            ),
        ] {
            let filter = parse_default_filter(&default).expect("a valid default filter");
            assert_eq!(filter.to_string(), directives.join(","), "{default:?}");
        }
    }

    #[test]
    fn a_default_directive_with_a_broken_field_list_is_rejected() {
        for default in [
            "info,orders[request{tenant=acme,}]=debug",
            "orders[request{tenant=acme,region=us=debug,info",
        ] {
            assert!(parse_default_filter(default).is_err(), "{default:?}");
        }
    }
}
