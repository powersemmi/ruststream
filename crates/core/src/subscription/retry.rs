//! What a subscription declares about its retries: who publishes the copies, and the cap and
//! dead-letter destination of one registration.

use super::NameText;
use core::marker::PhantomData;

use crate::Bare;

#[cfg(doc)]
use super::{RedeliveryAddressed, SubscriptionSource};

/// Who publishes the copies a subscription's retries are made of, and who names where they go.
///
/// Every descriptor answers with [`SubscriptionSource::Copies`], and the answer is one of a closed
/// set: [`AddressedCopies`] where this process publishes them and the descriptor knows the
/// destination, [`NamedCopies`] where this process publishes them and the mount site names the
/// destination, [`Bare`] over either of those two where the subscription reads the payload alone,
/// [`Counted`] over any of these four where the broker also counts the deliveries, and
/// [`BrokerMoves`] where the server or the client library moves the delivery itself. A count
/// written on a copy is never read back through [`Bare`], so no publisher, the one
/// `.out_retry(policy)` names included, gives such a subscription a count: `max_retries(..)` needs
/// [`Counted`] there. A lone `dead_letter(..)` allows no retry and needs no count.
/// It decides three things at the mount site - whether `.out_retry(policy)` has a publisher to
/// customise, whether the runtime pairs one of its own, and whether the registration owes a
/// destination.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
///
/// use ruststream::{
///     AddressedCopies, RedeliveryAddress, RedeliveryAddressed, Subscribe, SubscriptionSource,
/// };
///
/// /// A broker crate's topic descriptor: the topic it reads is also where a copy reaches it again,
/// /// so this process publishes the copies and the descriptor knows where to.
/// #[derive(Debug, Clone)]
/// struct Topic {
///     name: Cow<'static, str>,
/// }
///
/// impl<C: Subscribe> SubscriptionSource<C> for Topic {
///     type Subscriber = C::Subscriber;
///     type Copies = AddressedCopies;
///
///     fn name(&self) -> &str {
///         &self.name
///     }
///
///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
///         connected.subscribe(&self.name).await
///     }
/// }
///
/// impl<C: Subscribe> RedeliveryAddressed<C> for Topic {
///     async fn redelivery_address(&self, _connected: &C) -> Result<RedeliveryAddress, C::Error> {
///         Ok(RedeliveryAddress::new(self.name.clone()))
///     }
/// }
/// ```
pub trait CopyPath: copy_path::Sealed {
    /// The path with [`Bare`] and [`Counted`] taken off: everything about a retry copy except its
    /// count is decided by this one.
    #[doc(hidden)]
    type Path: CopyPath;

    /// Whether the broker counts the deliveries of the subscription itself.
    #[doc(hidden)]
    const COUNTS: bool;

    /// Whether the deliveries of the subscription arrive with the headers written on a copy.
    #[doc(hidden)]
    const READS_HEADERS: bool;
}

pub(crate) mod copy_path {
    use crate::DeclareRetryError;

    /// Keeps the set of copy paths to the ones the runtime knows how to act on, and answers for
    /// each of them what a registration mounted by a bare subscription name may declare on a
    /// broker that maps no declaration of its own.
    pub trait Sealed {
        /// Whether a non-empty retry declaration survives on this copy path when nothing but the
        /// default takes it.
        fn declared_by_name(broker: &'static str) -> Result<(), DeclareRetryError>;
    }

    impl Sealed for super::AddressedCopies {
        /// The runtime publishes this subscription's copies, so it applies the declaration.
        fn declared_by_name(_broker: &'static str) -> Result<(), DeclareRetryError> {
            Ok(())
        }
    }

    impl Sealed for super::NamedCopies {
        /// The same: the mount site names where the copies go, and the runtime publishes them.
        fn declared_by_name(_broker: &'static str) -> Result<(), DeclareRetryError> {
            Ok(())
        }
    }

    impl<Path: super::PlainCopies> Sealed for crate::Bare<Path> {
        fn declared_by_name(broker: &'static str) -> Result<(), DeclareRetryError> {
            Path::declared_by_name(broker)
        }
    }

    impl<Path: super::Countable> Sealed for super::Counted<Path> {
        fn declared_by_name(broker: &'static str) -> Result<(), DeclareRetryError> {
            Path::declared_by_name(broker)
        }
    }

    impl Sealed for super::BrokerMoves {
        /// Nothing in this process moves a spent delivery here, so a declaration nobody maps is a
        /// declaration nobody applies.
        fn declared_by_name(broker: &'static str) -> Result<(), DeclareRetryError> {
            Err(DeclareRetryError::Unsupported { broker })
        }
    }
}

/// The copy path of a subscription whose retries this process publishes, to a destination the
/// descriptor knows: a subject, a topic, a queue, a stream key.
///
/// A descriptor that declares it implements [`RedeliveryAddressed`], which is where that
/// destination comes from - the address is a property of the type, not an answer checked at
/// startup. The runtime pairs a retry publisher for every registration on such a descriptor, from
/// the broker's [`DefaultPublish`](crate::DefaultPublish) policy; `.out_retry(policy)` replaces
/// it, and `.to(name)` on that position overrides the address.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use std::time::Duration;
///
/// use ruststream::memory::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber("orders")]
/// async fn reconcile(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "not ready yet");
///     HandlerOutcome::retry_after(Duration::from_secs(30))
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         // The subject is the copies' address; `.to(..)` sends them to a queue of their own.
///         b.include(reconcile).out_retry(Publish).to("orders.retry")
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct AddressedCopies;

impl CopyPath for AddressedCopies {
    type Path = Self;
    const COUNTS: bool = false;
    const READS_HEADERS: bool = true;
}

/// The copy path of a subscription whose retries this process publishes but cannot address: a
/// wildcard subject, an MQTT filter, a Pulsar pattern, a list of topics.
///
/// One subscription like this reads many destinations, so the descriptor has no single answer and
/// the mount site names one: `.out_retry(policy).to("orders")` for a fixed destination, or a
/// publish transform that names it per delivery. A registration that names neither does not
/// compile on a [`Router`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.Router.html) chain; mounted directly in a broker scope, it
/// compiles and the app refuses to start, with an error naming the subscription and the
/// descriptor.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use std::time::Duration;
///
/// use ruststream::memory::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[subscriber(MemoryPattern::new("orders.*"))]
/// async fn reconcile(order: &Order) -> HandlerOutcome {
///     tracing::info!(order.id, "not ready yet");
///     HandlerOutcome::retry_after(Duration::from_secs(30))
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         // A pattern reads many subjects and names none, so the mount site says where copies go.
///         b.include(reconcile).out_retry(Publish).to("orders.retry")
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct NamedCopies;

impl CopyPath for NamedCopies {
    type Path = Self;
    const COUNTS: bool = false;
    const READS_HEADERS: bool = true;
}

/// The copy path of a subscription whose deliveries the broker moves itself.
///
/// A queue with a delivery limit and a dead-letter exchange, a Pub/Sub subscription with a
/// dead-letter policy, an SQS redrive policy: the server applies the registration's declaration
/// and this process publishes nothing. `.out_retry(policy)` is a compile error on such a
/// descriptor, because there is no publisher to customise, and the runtime pairs none.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
///
/// use ruststream::{BrokerMoves, ConnectedBroker, RetryDeclaration};
/// use ruststream::{Subscribe, SubscriptionSource};
///
/// /// The broker crate's own channel call: declares a queue with its limit and dead-letter
/// /// exchange.
/// trait DeclareQueue: ConnectedBroker {
///     fn declare_queue(
///         &self,
///         name: &str,
///         delivery_limit: Option<u32>,
///         dead_letter: Option<&str>,
///     ) -> impl Future<Output = Result<(), Self::Error>> + Send;
/// }
///
/// /// A broker crate's queue with a delivery limit and a dead-letter exchange: the server moves a
/// /// spent delivery itself, so this process publishes no copies.
/// #[derive(Debug, Clone)]
/// struct Queue {
///     name: Cow<'static, str>,
///     delivery_limit: Option<u32>,
///     dead_letter: Option<String>,
/// }
///
/// impl<C: Subscribe + DeclareQueue> SubscriptionSource<C> for Queue {
///     type Subscriber = C::Subscriber;
///     type Copies = BrokerMoves;
///
///     fn name(&self) -> &str {
///         &self.name
///     }
///
///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
///         connected
///             .declare_queue(&self.name, self.delivery_limit, self.dead_letter.as_ref().map(|name| name.as_ref()))
///             .await?;
///         connected.subscribe(&self.name).await
///     }
///
///     fn declare_retry(mut self, declaration: &RetryDeclaration) -> Self {
///         // The queue's limit counts deliveries, the first one included.
///         self.delivery_limit =
///             declaration.max_retries().map(|retries| retries.saturating_add(1));
///         self.dead_letter = declaration.dead_letter().map(str::to_owned);
///         self
///     }
/// }
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct BrokerMoves;

impl CopyPath for BrokerMoves {
    type Path = Self;
    const COUNTS: bool = false;
    const READS_HEADERS: bool = true;
}

/// What one registration declared about its retries: how many a failed delivery gets, and
/// where it goes when none is left.
///
/// Built by the mount site's `max_retries(..)` and `dead_letter(..)` steps and handed to the
/// subscription descriptor through
/// [`declare_retry`](SubscriptionSource::declare_retry) before the subscription opens. A
/// descriptor whose broker moves the message itself reads it here and configures the queue, the
/// subscription or the consumer with it; everywhere else the runtime applies it on the retry
/// path.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
///
/// use ruststream::{BrokerMoves, ConnectedBroker, RetryDeclaration};
/// use ruststream::{Subscribe, SubscriptionSource};
///
/// /// The broker crate's own channel call: declares a queue with its arguments.
/// trait DeclareQueue: ConnectedBroker {
///     fn declare_queue(
///         &self,
///         name: &str,
///         arguments: &[(&'static str, String)],
///     ) -> impl Future<Output = Result<(), Self::Error>> + Send;
/// }
///
/// /// A broker crate's queue: the server enforces the delivery limit and dead-letters the
/// /// delivery that exhausts it.
/// #[derive(Debug, Clone)]
/// struct Queue {
///     name: Cow<'static, str>,
///     arguments: Vec<(&'static str, String)>,
/// }
///
/// impl<C: Subscribe + DeclareQueue> SubscriptionSource<C> for Queue {
///     type Subscriber = C::Subscriber;
///     type Copies = BrokerMoves;
///
///     fn name(&self) -> &str {
///         &self.name
///     }
///
///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
///         connected.declare_queue(&self.name, &self.arguments).await?;
///         connected.subscribe(&self.name).await
///     }
///
///     fn declare_retry(mut self, declaration: &RetryDeclaration) -> Self {
///         // The queue's own arguments carry what the mount site declared.
///         if let Some(limit) = declaration.max_retries() {
///             self.arguments.push(("x-delivery-limit", limit.to_string()));
///         }
///         if let Some(exchange) = declaration.dead_letter() {
///             self.arguments
///                 .push(("x-dead-letter-exchange", exchange.to_owned()));
///         }
///         self
///     }
/// }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct RetryDeclaration {
    max_retries: Option<u32>,
    dead_letter: Option<NameText>,
}

impl RetryDeclaration {
    /// The declaration of a registration that declared nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{DeclareRetryError, RetryDeclaration, Subscribe};
    ///
    /// /// What the runtime declares for
    /// /// `b.include(reconcile).max_retries(4).dead_letter("orders.dead")`.
    /// fn declare<C: Subscribe>(connected: &C) -> Result<(), DeclareRetryError> {
    ///     let declared = RetryDeclaration::new()
    ///         .with_max_retries(4)
    ///         .with_dead_letter("orders.dead");
    ///     connected.declare_retry("orders", &declared)
    /// }
    /// ```
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_retries: None,
            dead_letter: None,
        }
    }

    /// Caps how many times a failed delivery of this registration is tried again, on top of the
    /// first attempt.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{DeclareRetryError, RetryDeclaration, Subscribe};
    ///
    /// /// What the runtime declares for `b.include(reconcile).max_retries(4)`.
    /// fn declare<C: Subscribe>(connected: &C) -> Result<(), DeclareRetryError> {
    ///     let declared = RetryDeclaration::new().with_max_retries(4);
    ///     connected.declare_retry("orders", &declared)
    /// }
    /// ```
    #[must_use]
    pub fn with_max_retries(mut self, retries: u32) -> Self {
        self.max_retries = Some(retries);
        self
    }

    /// Names where a delivery goes once no retry is left. Without a cap of its own the
    /// declaration allows none.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{DeclareRetryError, RetryDeclaration, Subscribe};
    ///
    /// /// What the runtime declares for `b.include(reconcile).dead_letter("orders.dead")`.
    /// fn declare<C: Subscribe>(connected: &C) -> Result<(), DeclareRetryError> {
    ///     let declared = RetryDeclaration::new().with_dead_letter("orders.dead");
    ///     connected.declare_retry("orders", &declared)
    /// }
    /// ```
    #[must_use]
    pub fn with_dead_letter(mut self, destination: impl Into<NameText>) -> Self {
        self.dead_letter = Some(destination.into());
        // A destination with no count is no retry, and a broker reads it in that one form.
        self.max_retries.get_or_insert(0);
        self
    }

    /// How many times a failed delivery is tried again, on top of the first attempt. `None` when
    /// the registration declared neither a cap nor a dead letter, so a message is retried without
    /// a limit.
    ///
    /// A broker crate that reads this answers for these cases.
    ///
    /// - A lone [`dead_letter`](Self::dead_letter) reads as zero, the same as a declared
    ///   `max_retries(0)` with a dead letter.
    /// - A crate that refuses any cap, because its server has no delivery limit, must let zero
    ///   with a dead letter through where its server can send a failed delivery away by itself.
    /// - A server that counts deliveries with the first one in them (`maxReceiveCount`,
    ///   `maxDeliveryAttempts`) takes `max_retries.saturating_add(1)`.
    /// - A server that counts redeliveries (`x-delivery-limit`) takes the number as it is.
    /// - A limit below the server's minimum is refused at startup.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::borrow::Cow;
    ///
    /// use ruststream::{BrokerMoves, ConnectedBroker, RetryDeclaration};
    /// use ruststream::{Subscribe, SubscriptionSource};
    ///
    /// /// The broker crate's own channel call: declares a queue with its arguments.
    /// trait DeclareQueue: ConnectedBroker {
    ///     fn declare_queue(
    ///         &self,
    ///         name: &str,
    ///         arguments: &[(&'static str, String)],
    ///     ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// }
    ///
    /// /// A broker crate's queue: the server enforces the delivery limit, which counts
    /// /// redeliveries, and dead-letters the delivery that exhausts it.
    /// #[derive(Debug, Clone)]
    /// struct Queue {
    ///     name: Cow<'static, str>,
    ///     arguments: Vec<(&'static str, String)>,
    /// }
    ///
    /// impl<C: Subscribe + DeclareQueue> SubscriptionSource<C> for Queue {
    ///     type Subscriber = C::Subscriber;
    ///     type Copies = BrokerMoves;
    ///
    ///     fn name(&self) -> &str {
    ///         &self.name
    ///     }
    ///
    ///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
    ///         connected.declare_queue(&self.name, &self.arguments).await?;
    ///         connected.subscribe(&self.name).await
    ///     }
    ///
    ///     fn declare_retry(mut self, declaration: &RetryDeclaration) -> Self {
    ///         if let Some(limit) = declaration.max_retries() {
    ///             self.arguments.push(("x-delivery-limit", limit.to_string()));
    ///         }
    ///         self
    ///     }
    /// }
    /// ```
    #[must_use]
    pub const fn max_retries(&self) -> Option<u32> {
        self.max_retries
    }

    /// Where a delivery goes once no retry is left. `None` when the registration named none, in
    /// which case that delivery is rejected instead.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::borrow::Cow;
    ///
    /// use ruststream::{BrokerMoves, ConnectedBroker, RetryDeclaration};
    /// use ruststream::{Subscribe, SubscriptionSource};
    ///
    /// /// The broker crate's own channel call: declares a queue with its arguments.
    /// trait DeclareQueue: ConnectedBroker {
    ///     fn declare_queue(
    ///         &self,
    ///         name: &str,
    ///         arguments: &[(&'static str, String)],
    ///     ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// }
    ///
    /// /// A broker crate's queue: the server enforces the delivery limit, which counts
    /// /// redeliveries, and dead-letters the delivery that exhausts it.
    /// #[derive(Debug, Clone)]
    /// struct Queue {
    ///     name: Cow<'static, str>,
    ///     arguments: Vec<(&'static str, String)>,
    /// }
    ///
    /// impl<C: Subscribe + DeclareQueue> SubscriptionSource<C> for Queue {
    ///     type Subscriber = C::Subscriber;
    ///     type Copies = BrokerMoves;
    ///
    ///     fn name(&self) -> &str {
    ///         &self.name
    ///     }
    ///
    ///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
    ///         connected.declare_queue(&self.name, &self.arguments).await?;
    ///         connected.subscribe(&self.name).await
    ///     }
    ///
    ///     fn declare_retry(mut self, declaration: &RetryDeclaration) -> Self {
    ///         if let Some(exchange) = declaration.dead_letter() {
    ///             self.arguments
    ///                 .push(("x-dead-letter-exchange", exchange.to_owned()));
    ///         }
    ///         self
    ///     }
    /// }
    /// ```
    #[must_use]
    pub fn dead_letter(&self) -> Option<&str> {
        #[cfg(feature = "alloc")]
        {
            self.dead_letter.as_deref()
        }
        #[cfg(not(feature = "alloc"))]
        {
            self.dead_letter
        }
    }

    /// Whether the registration declared neither a cap nor a destination, which is what lets a
    /// broker leave its own topology untouched.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::borrow::Cow;
    ///
    /// use ruststream::{BrokerMoves, ConnectedBroker, RetryDeclaration};
    /// use ruststream::{Subscribe, SubscriptionSource};
    ///
    /// /// The broker crate's own channel call: declares a queue with its arguments.
    /// trait DeclareQueue: ConnectedBroker {
    ///     fn declare_queue(
    ///         &self,
    ///         name: &str,
    ///         arguments: &[(&'static str, String)],
    ///     ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// }
    ///
    /// /// A broker crate's queue: the server enforces the delivery limit, which counts
    /// /// redeliveries, and dead-letters the delivery that exhausts it.
    /// #[derive(Debug, Clone)]
    /// struct Queue {
    ///     name: Cow<'static, str>,
    ///     arguments: Vec<(&'static str, String)>,
    /// }
    ///
    /// impl<C: Subscribe + DeclareQueue> SubscriptionSource<C> for Queue {
    ///     type Subscriber = C::Subscriber;
    ///     type Copies = BrokerMoves;
    ///
    ///     fn name(&self) -> &str {
    ///         &self.name
    ///     }
    ///
    ///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
    ///         connected.declare_queue(&self.name, &self.arguments).await?;
    ///         connected.subscribe(&self.name).await
    ///     }
    ///
    ///     fn declare_retry(mut self, declaration: &RetryDeclaration) -> Self {
    ///         // An empty declaration leaves the queue as the operator configured it.
    ///         if declaration.declares_nothing() {
    ///             return self;
    ///         }
    ///         if let Some(limit) = declaration.max_retries() {
    ///             self.arguments.push(("x-delivery-limit", limit.to_string()));
    ///         }
    ///         if let Some(exchange) = declaration.dead_letter() {
    ///             self.arguments
    ///                 .push(("x-dead-letter-exchange", exchange.to_owned()));
    ///         }
    ///         self
    ///     }
    /// }
    /// ```
    #[must_use]
    pub const fn declares_nothing(&self) -> bool {
        self.max_retries.is_none() && self.dead_letter.is_none()
    }
}

/// The copy paths [`Bare`] wraps: the two this process publishes on. Machinery.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`Bare<{Self}>` is not a copy path",
    label = "`Bare` wraps a path this process publishes copies on",
    note = "write `Bare<AddressedCopies>` or `Bare<NamedCopies>`; where the broker also counts the \
            deliveries, write `Counted<Bare<..>>`"
)]
pub trait PlainCopies: CopyPath {}

impl PlainCopies for AddressedCopies {}
impl PlainCopies for NamedCopies {}

/// The copy paths [`Counted`] wraps: the ones this process publishes on. Machinery.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`Counted<{Self}>` is not a copy path",
    label = "`Counted` wraps a path this process publishes copies on",
    note = "write `Counted<AddressedCopies>`, `Counted<NamedCopies>` or either of them over \
            `Bare<..>`; a descriptor whose broker moves the delivery itself declares \
            `Copies = BrokerMoves`"
)]
pub trait Countable: CopyPath {}

impl Countable for AddressedCopies {}
impl Countable for NamedCopies {}
impl<Path: PlainCopies> Countable for Bare<Path> {}

/// The copy path of `Path` where the broker also counts the deliveries of the subscription itself.
///
/// `Path` is [`AddressedCopies`] or [`NamedCopies`], or either of them under [`Bare`]: this process
/// publishes the retry copies and the dead letter the way that path says. The promise is on top of
/// it: the broker redelivers and reports the count through
/// [`redelivery_count`](crate::IncomingMessage::redelivery_count), after an immediate retry and
/// after a delayed one, so a `max_retries(..)` cap holds with nothing on the message. The
/// delivery therefore holds a delay itself
/// ([`supports_nack_after`](crate::Settle::supports_nack_after)): a copy the runtime published
/// would be counted from one. The conformance suite's `retry::counted` holds a broker to the
/// promise.
///
/// A broker crate whose subscription reads the payload alone declares `Counted<Bare<..>>` to allow
/// a cap over it: the broker's count is the only one such a subscription can have. A `Counted`
/// descriptor implements [`CountsDeliveries`](crate::CountsDeliveries) beside it, which says which
/// of its values keep no count; without it no cap and no dead letter mounts over the descriptor.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
///
/// use ruststream::{
///     AddressedCopies, Counted, CountsDeliveries, RedeliveryAddress, RedeliveryAddressed,
///     Subscribe, SubscriptionSource,
/// };
///
/// /// Which entries of its group a subscription reads.
/// #[derive(Debug, Clone, Copy)]
/// enum ReadMode {
///     /// Claims the entries nobody acknowledged, which the server counts.
///     Pending,
///     /// Reads new entries only.
///     Fresh,
/// }
///
/// /// A broker crate's stream descriptor.
/// #[derive(Debug, Clone)]
/// struct Entries {
///     stream: Cow<'static, str>,
///     mode: ReadMode,
/// }
///
/// impl<C: Subscribe> SubscriptionSource<C> for Entries {
///     type Subscriber = C::Subscriber;
///     type Copies = Counted<AddressedCopies>;
///
///     fn name(&self) -> &str {
///         &self.stream
///     }
///
///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
///         connected.subscribe(&self.stream).await
///     }
/// }
///
/// impl<C: Subscribe> CountsDeliveries<C> for Entries {
///     fn uncounted(&self) -> Option<&'static str> {
///         match self.mode {
///             ReadMode::Pending => None,
///             ReadMode::Fresh => Some(
///                 "The `fresh` read mode hands an entry out once. Read in the `pending` mode, or \
///                  name a publisher that writes headers with `.out_retry(policy)`",
///             ),
///         }
///     }
/// }
///
/// impl<C: Subscribe> RedeliveryAddressed<C> for Entries {
///     async fn redelivery_address(&self, _connected: &C) -> Result<RedeliveryAddress, C::Error> {
///         Ok(RedeliveryAddress::new(self.stream.clone()))
///     }
/// }
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Counted<Path>(PhantomData<fn() -> Path>);

impl<Path: Countable> CopyPath for Counted<Path> {
    type Path = Path::Path;
    const COUNTS: bool = true;
    const READS_HEADERS: bool = Path::READS_HEADERS;
}

impl<Path: PlainCopies> CopyPath for Bare<Path> {
    type Path = Path::Path;
    const COUNTS: bool = false;
    const READS_HEADERS: bool = false;
}

/// The copy paths whose descriptor knows the address of its copies: [`AddressedCopies`], and
/// [`Bare`] or [`Counted`] over it.
///
/// [`RedeliveryAddressed`] requires one of them. A descriptor whose copy path is chosen by a type
/// parameter bounds that parameter's associated type with this trait, and its
/// `RedeliveryAddressed` impl then holds for every choice.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
/// use std::marker::PhantomData;
///
/// use ruststream::{
///     AddressedCopies, AddressesCopies, Bare, RedeliveryAddress, RedeliveryAddressed, Subscribe,
///     SubscriptionSource,
/// };
///
/// /// How a broker crate's queue reads its entries, chosen by the service.
/// trait Envelope: Send + 'static {
///     /// The copy path the envelope leaves the queue with.
///     type Copies: AddressesCopies;
/// }
///
/// /// Entries with headers.
/// struct Framed;
///
/// impl Envelope for Framed {
///     type Copies = AddressedCopies;
/// }
///
/// /// Entries that are the payload alone.
/// struct Raw;
///
/// impl Envelope for Raw {
///     type Copies = Bare<AddressedCopies>;
/// }
///
/// struct Queue<Env> {
///     name: Cow<'static, str>,
///     envelope: PhantomData<fn() -> Env>,
/// }
///
/// impl<C: Subscribe, Env: Envelope> SubscriptionSource<C> for Queue<Env> {
///     type Subscriber = C::Subscriber;
///     type Copies = Env::Copies;
///
///     fn name(&self) -> &str {
///         &self.name
///     }
///
///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
///         connected.subscribe(&self.name).await
///     }
/// }
///
/// impl<C: Subscribe, Env: Envelope> RedeliveryAddressed<C> for Queue<Env> {
///     async fn redelivery_address(&self, _connected: &C) -> Result<RedeliveryAddress, C::Error> {
///         Ok(RedeliveryAddress::new(self.name.clone()))
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "a descriptor that implements `RedeliveryAddressed` declares \
               `Copies = AddressedCopies`, `Bare<AddressedCopies>` or `Counted<..>` over either, not \
               `{Self}`",
    label = "`RedeliveryAddressed` is for a descriptor whose copies go back to one address it \
             knows",
    note = "declare `AddressedCopies`, or remove the `RedeliveryAddressed` impl where the \
            descriptor reads many destinations or the broker moves the delivery itself"
)]
pub trait AddressesCopies: CopyPath<Path = AddressedCopies> {}

impl AddressesCopies for AddressedCopies {}
impl<Path: AddressesCopies + Countable> AddressesCopies for Counted<Path> {}
impl<Path: AddressesCopies + PlainCopies> AddressesCopies for Bare<Path> {}

/// The copy paths a [`CountsDeliveries`](crate::CountsDeliveries) descriptor declares:
/// [`Counted`] over any path.
///
/// A descriptor whose copy path is chosen by a type parameter bounds that parameter's associated
/// type with this trait, and its `CountsDeliveries` impl then holds for every choice.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
/// use std::marker::PhantomData;
///
/// use ruststream::{
///     AddressedCopies, Bare, Counted, CountedPath, CountsDeliveries, Subscribe,
///     SubscriptionSource,
/// };
///
/// /// How a broker crate's stream reads its entries, chosen by the service.
/// trait Envelope: Send + 'static {
///     /// The copy path the envelope leaves the stream with.
///     type Copies: CountedPath;
/// }
///
/// /// Entries with headers.
/// struct Framed;
///
/// impl Envelope for Framed {
///     type Copies = Counted<AddressedCopies>;
/// }
///
/// /// Entries that are the payload alone.
/// struct Raw;
///
/// impl Envelope for Raw {
///     type Copies = Counted<Bare<AddressedCopies>>;
/// }
///
/// struct Stream<Env> {
///     name: Cow<'static, str>,
///     envelope: PhantomData<fn() -> Env>,
/// }
///
/// impl<C: Subscribe, Env: Envelope> SubscriptionSource<C> for Stream<Env> {
///     type Subscriber = C::Subscriber;
///     type Copies = Env::Copies;
///
///     fn name(&self) -> &str {
///         &self.name
///     }
///
///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
///         connected.subscribe(&self.name).await
///     }
/// }
///
/// impl<C: Subscribe, Env: Envelope> CountsDeliveries<C> for Stream<Env> {
///     fn uncounted(&self) -> Option<&'static str> {
///         None
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`CountsDeliveries` is for a descriptor that declares `Copies = Counted<..>`, and \
               this one declares `{Self}`",
    label = "this copy path says the broker keeps no count",
    note = "declare `Counted<..>` if the broker counts the deliveries, or remove the \
            `CountsDeliveries` impl",
    note = "a copy path chosen by a type parameter is bounded by `CountedPath`"
)]
pub trait CountedPath: CopyPath {}

impl<Path: Countable> CountedPath for Counted<Path> {}

#[cfg(test)]
mod tests {
    use super::copy_path::Sealed;
    use super::{AddressedCopies, BrokerMoves, CopyPath, Counted, NamedCopies, RetryDeclaration};
    use crate::Bare;

    #[test]
    fn a_lone_dead_letter_reads_as_no_retry() {
        let lone = RetryDeclaration::new().with_dead_letter("dead");
        assert_eq!(lone.max_retries(), Some(0));
        assert_eq!(
            lone,
            RetryDeclaration::new()
                .with_max_retries(0)
                .with_dead_letter("dead")
        );
    }

    #[test]
    fn a_declared_count_wins_over_a_dead_letter_in_either_order() {
        let before = RetryDeclaration::new()
            .with_max_retries(3)
            .with_dead_letter("dead");
        let after = RetryDeclaration::new()
            .with_dead_letter("dead")
            .with_max_retries(3);
        assert_eq!(before.max_retries(), Some(3));
        assert_eq!(before, after);
    }

    #[test]
    fn a_declaration_without_a_dead_letter_has_no_count_of_its_own() {
        assert_eq!(RetryDeclaration::new().max_retries(), None);
    }

    #[test]
    fn a_bare_path_reads_no_headers_and_is_declared_by_name_as_its_path_is() {
        assert_eq!(
            [
                (
                    Bare::<AddressedCopies>::COUNTS,
                    Bare::<AddressedCopies>::READS_HEADERS
                ),
                (
                    Bare::<NamedCopies>::COUNTS,
                    Bare::<NamedCopies>::READS_HEADERS
                ),
                (
                    Counted::<Bare<AddressedCopies>>::COUNTS,
                    Counted::<Bare<AddressedCopies>>::READS_HEADERS,
                ),
                (
                    Counted::<Bare<NamedCopies>>::COUNTS,
                    Counted::<Bare<NamedCopies>>::READS_HEADERS,
                ),
            ],
            [(false, false), (false, false), (true, false), (true, false)],
        );
        assert!(Bare::<AddressedCopies>::declared_by_name("queue").is_ok());
        assert!(Bare::<NamedCopies>::declared_by_name("queue").is_ok());
        assert!(Counted::<Bare<AddressedCopies>>::declared_by_name("queue").is_ok());
        assert!(Counted::<Bare<NamedCopies>>::declared_by_name("queue").is_ok());
    }

    #[test]
    fn a_path_without_bare_reads_headers() {
        assert_eq!(
            [
                AddressedCopies::READS_HEADERS,
                NamedCopies::READS_HEADERS,
                BrokerMoves::READS_HEADERS,
                Counted::<AddressedCopies>::READS_HEADERS,
                Counted::<NamedCopies>::READS_HEADERS,
            ],
            [true; 5],
        );
    }

    #[test]
    fn a_counted_path_counts_and_is_declared_by_name_as_its_path_is() {
        assert_eq!(
            [
                AddressedCopies::COUNTS,
                NamedCopies::COUNTS,
                BrokerMoves::COUNTS,
                Counted::<AddressedCopies>::COUNTS,
                Counted::<NamedCopies>::COUNTS,
            ],
            [false, false, false, true, true],
        );
        assert!(Counted::<AddressedCopies>::declared_by_name("queue").is_ok());
        assert!(Counted::<NamedCopies>::declared_by_name("queue").is_ok());
    }
}
