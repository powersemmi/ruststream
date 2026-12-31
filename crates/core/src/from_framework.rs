//! The value that shows a publish came from the framework.

/// Shows that a publish came through the framework: the last argument of
/// [`Publisher::send`](crate::Publisher::send), [`Transaction::send`](crate::Transaction::send) and
/// [`Requester::send_request`](crate::Requester::send_request).
///
/// A service publishes through the message builder (`publisher.message(&order).publish()`), which
/// applies what the mount site gave the publisher: the codec, the typed headers, the transforms,
/// the view the test harness has of the slot. The methods a broker implements go past all of
/// that, so they take this value, and only the framework makes one. It is empty and costs
/// nothing.
///
/// A broker's publisher ignores it. A layer over another publisher passes on the one it was
/// given.
///
/// # Examples
///
/// A layer that writes one line per message and leaves the rest to the publisher it wraps:
///
/// ```
/// use ruststream::{FromFramework, Headers, OutgoingFor, PublishOutcome, Publisher};
///
/// #[derive(Clone)]
/// struct Logged<P>(P);
///
/// impl<P: Publisher> Publisher for Logged<P> {
///     type Payload = P::Payload;
///     type Error = P::Error;
///     type Options = P::Options;
///
///     async fn send<'msg>(
///         &self,
///         msg: OutgoingFor<'msg, Self::Payload>,
///         options: Option<&Self::Options>,
///         by: FromFramework,
///     ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
///         println!("to {}", msg.name());
///         self.0.send(msg, options, by).await
///     }
///
///     fn base_headers(&self) -> Option<&Headers> {
///         self.0.base_headers()
///     }
///
///     fn carries_headers(&self, destination: &str) -> bool {
///         self.0.carries_headers(destination)
///     }
/// }
/// ```
///
/// A service does not make one:
///
/// ```compile_fail,E0423
/// let by = ruststream::FromFramework(());
/// ```
#[derive(Debug, Clone, Copy)]
pub struct FromFramework(());

impl FromFramework {
    /// The value, for the crates of the framework, the conformance suite and a broker crate that
    /// is used without the framework.
    // A constant and not a constructor: rustc offers a type's constructors to whoever writes the
    // type's private fields, and that is the one place this must not be offered.
    #[doc(hidden)]
    pub const __VALUE: Self = Self(());
}
