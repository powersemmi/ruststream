//! Subscription descriptors: how a handler is bound to one broker subscription.
//!
//! A [`SubscriptionSource`] is the value a broker crate exposes as its subscriber configuration:
//! it carries everything needed to open one subscription (subject / name, consumer group,
//! durable name, delivery policy, ...) and knows how to turn that into a live [`Subscriber`]
//! against a connected broker. The default [`Name`] source covers brokers that only need a name
//! string (those implementing [`Subscribe`]); richer brokers ship their own sources.
//!
//! This is the seam the `#[subscriber(..)]` macro and the application object build on: the macro
//! takes a source (a name string or a broker config value), the runtime resolves it once against
//! the [`ConnectedBroker`] form produced by [`Broker::connect`](crate::Broker::connect).

#[cfg(feature = "alloc")]
use alloc::borrow::Cow;
use core::fmt;

#[cfg(doc)]
use crate::Subscribe;
#[cfg(feature = "asyncapi")]
use crate::bindings::Bindings;
use crate::{ConnectedBroker, DeclareRetryError, Subscriber};

mod retry;
mod sources;

/// The text of a name a descriptor or a declaration holds: a `Cow<'static, str>` with `alloc`, a
/// `&'static str` without, where a name is a literal of the program.
#[cfg(feature = "alloc")]
pub type NameText = Cow<'static, str>;
/// The text of a name a descriptor or a declaration holds: a `Cow<'static, str>` with `alloc`, a
/// `&'static str` without, where a name is a literal of the program.
#[cfg(not(feature = "alloc"))]
pub type NameText = &'static str;

/// The text of a name, borrowed.
#[cfg(feature = "alloc")]
pub(crate) fn name_str(name: &NameText) -> &str {
    name.as_ref()
}

/// The text of a name, borrowed.
#[cfg(not(feature = "alloc"))]
pub(crate) const fn name_str(name: &NameText) -> &str {
    name
}

/// The text of a name when it is a literal of the program: a borrowed `Cow`, or the `&'static str`
/// itself.
#[cfg(feature = "alloc")]
pub(crate) fn static_text(name: &NameText) -> Option<&'static str> {
    match name {
        Cow::Borrowed(literal) => Some(literal),
        Cow::Owned(_) => None,
    }
}

/// The text of a name when it is a literal of the program: a borrowed `Cow`, or the `&'static str`
/// itself.
#[cfg(not(feature = "alloc"))]
#[expect(clippy::unnecessary_wraps, reason = "one signature for both variants")]
pub(crate) const fn static_text(name: &NameText) -> Option<&'static str> {
    Some(*name)
}

pub(crate) use retry::copy_path;
pub use retry::{
    AddressedCopies, AddressesCopies, BrokerMoves, CopyPath, Counted, CountedPath, NamedCopies,
    RetryDeclaration,
};
pub use sources::{FromName, Name, StartAt, Unnamed};

/// A description of one subscription, resolved against a connected broker at startup.
///
/// The runtime calls [`subscribe`] once, against the [`ConnectedBroker`] witness produced
/// by [`Broker::connect`](crate::Broker::connect), to obtain the live [`Subscriber`]. The
/// associated [`Subscriber`](Self::Subscriber) type lives on the source rather than the
/// broker, so a single broker can offer several subscription kinds with different
/// subscriber types (for example `Redis` pub/sub versus streams).
///
/// # Implementing it
///
/// [`Subscribe`](crate::Subscribe) covers a subscription a name alone identifies. One that
/// needs settings of the broker's own (a consumer group, a durable name, a delivery policy)
/// gets a descriptor type implementing this trait.
///
/// - Give it an associated constructor, `OrdersStream::new("orders", "workers")`, not a
///   free function: a service names it in the attribute,
///   `#[subscriber(OrdersStream::new(..))]`, and the macro reads the type out of the call.
///   A builder chain on it works too (`OrdersStream::new("orders").durable("workers")`) as
///   long as each method returns `Self`.
/// - Derive `Clone`: a mount rebuilds the configuration per registration, so one definition
///   can be mounted on two brokers at once.
/// - A kind identified by one name and nothing else also implements [`FromName`], which
///   makes the bare kind legal in the attribute.
/// - Answer [`Copies`](Self::Copies). [`AddressedCopies`] and [`NamedCopies`] pair a retry
///   publisher for every registration from the broker's
///   [`DefaultPublish`](crate::DefaultPublish) policy, so a descriptor declaring either
///   over a broker without one does not compile. Where native redelivery depends on a
///   field's value rather than on the type (a queue without a delay setting has none of its
///   own), the descriptor keeps a copy path open.
/// - Read the registration's cap and dead-letter destination in
///   [`declare_retry`](Self::declare_retry) where the broker has a mechanism for them.
///
/// `conformance::harness::redelivery_address` checks an [`AddressedCopies`] descriptor's
/// answer, and `conformance::retry::broker_moves` a [`BrokerMoves`] descriptor's mapping of
/// the cap. Settings a service adds at the mount site reach the descriptor through an
/// extension trait over
/// [`SubscriberBuilder`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.SubscriberBuilder.html),
/// and protocol bindings for the `AsyncAPI` document come from its `*_bindings` methods.
///
/// [`subscribe`]: Self::subscribe
///
/// # Examples
///
/// ```
/// use ruststream::{ConnectedBroker, SubscriptionSource};
///
/// async fn open<C, S>(source: S, connected: &C) -> Result<S::Subscriber, C::Error>
/// where
///     C: ConnectedBroker,
///     S: SubscriptionSource<C>,
/// {
///     source.subscribe(connected).await
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not open a subscription on `{C}`",
    label = "not a subscription source for this broker",
    note = "a subscriber left unnamed carries `Unnamed<..>` until the mount site names it: \
                    `b.include(handle.name(\"orders\"))`",
    note = "otherwise the source belongs to a different broker than the one being mounted \
                    on"
)]
pub trait SubscriptionSource<C: ConnectedBroker> {
    /// The subscriber type this source opens.
    type Subscriber: Subscriber;

    /// Who publishes the copies this subscription's retries are made of, and who names where
    /// they go: [`AddressedCopies`], [`NamedCopies`], [`Bare`](crate::Bare) over either,
    /// [`Counted`] over any of these four, or [`BrokerMoves`].
    ///
    /// Answer [`AddressedCopies`] where one subscription reads one destination this process can
    /// publish to, and implement [`RedeliveryAddressed`] beside it - the copy path requires it.
    /// Answer [`NamedCopies`] where the subscription reads many (a wildcard, a filter, a
    /// pattern, a list) and the mount site has to name one. Answer [`BrokerMoves`] where the
    /// broker applies a delivery limit and a dead-letter destination on its own (a quorum queue
    /// with `x-delivery-limit` and an `x-dead-letter-exchange`, a Pub/Sub dead-letter policy,
    /// an SQS redrive policy, a Pulsar `DeadLetterPolicy`); that makes `.out_retry(..)` a
    /// compile error at every mount site of this descriptor, because there is no publisher of
    /// this process's to customise.
    ///
    /// Wrap [`AddressedCopies`] or [`NamedCopies`] in [`Bare`](crate::Bare) where the
    /// subscription reads the payload alone: a count written on a copy is never read back,
    /// whichever publisher sends it. Wrap any of these four in [`Counted`] where the broker also
    /// counts the deliveries of the subscription itself, and implement
    /// [`CountsDeliveries`](crate::CountsDeliveries) beside it.
    type Copies: CopyPath;

    /// The name (subject / channel) this subscription binds to.
    ///
    /// Used for handler metadata and `AsyncAPI` generation; it need not be the only routing
    /// information the source carries.
    fn name(&self) -> &str;

    /// The name as a literal of the program, when the descriptor holds it as one.
    ///
    /// A build without `alloc` keeps a subscription's name in a fixed room and refuses to start
    /// on a longer one, because nothing there can own a name built at run time. A descriptor that
    /// holds a `&'static str` (or a `Cow::Borrowed`) answers it here, and the runtime then holds
    /// the name whole, of any length, without copying it. The default answers `None`, which is
    /// always correct: the runtime copies [`name`](Self::name) into its fixed room instead.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::borrow::Cow;
    ///
    /// use ruststream::{AddressedCopies, Subscribe, SubscriptionSource};
    ///
    /// /// A topic descriptor whose name may be a literal of the service or a name built from
    /// /// its configuration.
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
    ///     // A borrowed name is a literal; an owned one was built at run time.
    ///     fn static_name(&self) -> Option<&'static str> {
    ///         match self.name {
    ///             Cow::Borrowed(literal) => Some(literal),
    ///             Cow::Owned(_) => None,
    ///         }
    ///     }
    ///
    ///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
    ///         connected.subscribe(&self.name).await
    ///     }
    /// }
    /// ```
    fn static_name(&self) -> Option<&'static str> {
        None
    }

    /// Opens the subscription against the connected broker. Called once at startup.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectedBroker::Error`] when the broker rejects the subscription or the
    /// transport fails.
    fn subscribe(self, connected: &C) -> impl Future<Output = Result<Self::Subscriber, C::Error>>;

    #[must_use]
    /// Takes the registration's retry declaration into the descriptor, before the subscription
    /// opens.
    ///
    /// Called once per registration, with what the mount site declared with `max_retries(..)`
    /// and `dead_letter(..)`. A broker that applies a delivery limit and a dead-letter
    /// destination itself reads them here and configures the subscription with them - and only
    /// when both are declared, because a native dead-letter policy needs both (a dead letter
    /// declared alone reads as a cap of zero). The default
    /// keeps the descriptor as it was, which leaves the declaration to the runtime.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::borrow::Cow;
    ///
    /// use ruststream::{AddressedCopies, ConnectedBroker, RedeliveryAddress};
    /// use ruststream::{RedeliveryAddressed, RetryDeclaration, Subscribe, SubscriptionSource};
    ///
    /// /// The broker crate's own channel call: declares a queue with its limit and dead-letter
    /// /// destination.
    /// trait DeclareQueue: ConnectedBroker {
    ///     fn declare_queue(
    ///         &self,
    ///         name: &str,
    ///         delivery_limit: Option<u32>,
    ///         dead_letter: Option<&str>,
    ///     ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// }
    ///
    /// /// A queue this broker declares itself, so it takes the declaration into its topology.
    /// #[derive(Debug, Clone)]
    /// struct Queue {
    ///     name: Cow<'static, str>,
    ///     delivery_limit: Option<u32>,
    ///     dead_letter: Option<Cow<'static, str>>,
    /// }
    ///
    /// impl<C: Subscribe + DeclareQueue> SubscriptionSource<C> for Queue {
    ///     type Subscriber = C::Subscriber;
    ///     type Copies = AddressedCopies;
    ///
    ///     fn name(&self) -> &str {
    ///         &self.name
    ///     }
    ///
    ///     async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
    ///         connected
    ///             .declare_queue(&self.name, self.delivery_limit, self.dead_letter.as_deref())
    ///             .await?;
    ///         connected.subscribe(&self.name).await
    ///     }
    ///
    ///     fn declare_retry(mut self, declaration: &RetryDeclaration) -> Self {
    ///         // The queue's limit counts deliveries, the first one included.
    ///         self.delivery_limit =
    ///             declaration.max_retries().map(|retries| retries.saturating_add(1));
    ///         self.dead_letter = declaration.dead_letter().map(|d| Cow::Owned(d.to_owned()));
    ///         self
    ///     }
    /// }
    ///
    /// // The queue is one destination, so it answers where a copy reaches it again.
    /// impl<C: Subscribe + DeclareQueue> RedeliveryAddressed<C> for Queue {
    ///     async fn redelivery_address(&self, _connected: &C) -> Result<RedeliveryAddress, C::Error> {
    ///         Ok(RedeliveryAddress::new(self.name.clone()))
    ///     }
    /// }
    /// ```
    fn declare_retry(self, declaration: &RetryDeclaration) -> Self
    where
        Self: Sized,
    {
        let _ = declaration;
        self
    }

    /// Carries the registration's declaration to the broker, at the same point and before the
    /// subscription opens.
    ///
    /// A descriptor of your own reads the declaration in [`declare_retry`](Self::declare_retry)
    /// and turns it into topology there, so it leaves this one at its default, which carries
    /// nothing. The core's [`Name`] source is the one descriptor that overrides it: a name
    /// alone says nothing about what a cap and a dead-letter destination mean for the
    /// subscription, so it hands both to [`Subscribe::declare_retry`], where the broker answers
    /// for the name it is about to open.
    ///
    /// # Errors
    ///
    /// Returns [`DeclareRetryError`] when the broker refuses the declaration, which fails the
    /// registration at startup, naming the subscription.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{ConnectedBroker, DeclareRetryError, RetryDeclaration, SubscriptionSource};
    ///
    /// fn declare<C, S>(
    ///     source: &S,
    ///     connected: &C,
    ///     declaration: &RetryDeclaration,
    /// ) -> Result<(), DeclareRetryError>
    /// where
    ///     C: ConnectedBroker,
    ///     S: SubscriptionSource<C>,
    /// {
    ///     source.declare_retry_on(connected, declaration)?;
    ///     Ok(())
    /// }
    /// ```
    fn declare_retry_on(
        &self,
        connected: &C,
        declaration: &RetryDeclaration,
    ) -> Result<(), DeclareRetryError> {
        let _ = (connected, declaration);
        Ok(())
    }

    #[cfg(feature = "asyncapi")]
    #[must_use]
    /// What this subscription adds to its channel in the generated `AsyncAPI` document.
    ///
    /// This is where a broker's own vocabulary reaches the document: a `RabbitMQ` queue's
    /// durability and its exchange, a Kafka topic's name where it differs from the channel id,
    /// a Pulsar namespace. The core never names a field of yours - it carries what you build
    /// with [`Binding`](crate::bindings::Binding) and writes `bindingVersion` for you.
    ///
    /// Three rules bound what belongs here. The value is computed from this descriptor alone,
    /// because the document is built before anything connects: a Kafka topic's real partition
    /// count, the topic behind a Pub/Sub subscription and an SQS queue's ARN cannot be reported
    /// from here at all. A credential never goes in, for the reason
    /// [`DescribeServer`](crate::DescribeServer) gives: the document is published and shared.
    /// And a protocol the specification has no binding for goes in
    /// [`Binding::extension`](crate::bindings::Binding::extension), because the protocol keys
    /// are a closed list.
    ///
    /// The default says nothing, and a broker that says nothing changes no document.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "asyncapi")]
    /// # fn main() -> Result<(), ruststream::asyncapi::BindingError> {
    /// use ruststream::asyncapi::{Binding, Bindings};
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::{Connected, SubscriptionSource};
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize)]
    /// struct AmqpChannel {
    ///     queue: Queue,
    /// }
    ///
    /// #[derive(Serialize)]
    /// struct Queue {
    ///     name: String,
    ///     durable: bool,
    /// }
    ///
    /// # struct RabbitQueue { name: String, durable: bool }
    /// # impl RabbitQueue {
    /// fn channel_bindings(&self) -> Bindings {
    ///     let body = AmqpChannel {
    ///         queue: Queue { name: self.name.clone(), durable: self.durable },
    ///     };
    ///     // A binding that fails to build is a binding the document goes without: a broker
    ///     // never holds up a service over a description of itself.
    ///     match Binding::new("amqp", "0.3.0", &body) {
    ///         Ok(binding) => Bindings::new().with(binding),
    ///         Err(_) => Bindings::new(),
    ///     }
    /// }
    /// # }
    /// # let queue = RabbitQueue { name: "orders".into(), durable: true };
    /// # assert!(!queue.channel_bindings().is_empty());
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "asyncapi"))]
    /// # fn main() {}
    /// ```
    fn channel_bindings(&self) -> Bindings {
        Bindings::new()
    }

    #[cfg(feature = "asyncapi")]
    #[must_use]
    /// What this subscription adds to its `receive` operation in the document.
    ///
    /// The consumer's own settings live here rather than on the channel: a NATS queue group, a
    /// Kafka consumer group, an MQTT `QoS`. The rules of
    /// [`channel_bindings`](Self::channel_bindings) apply unchanged.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "asyncapi")]
    /// # fn main() -> Result<(), ruststream::asyncapi::BindingError> {
    /// use ruststream::asyncapi::{Binding, Bindings};
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize)]
    /// struct NatsOperation {
    ///     queue: String,
    /// }
    ///
    /// # struct NatsQueue { group: String }
    /// # impl NatsQueue {
    /// fn operation_bindings(&self) -> Bindings {
    ///     let body = NatsOperation { queue: self.group.clone() };
    ///     match Binding::new("nats", "0.1.0", &body) {
    ///         Ok(binding) => Bindings::new().with(binding),
    ///         Err(_) => Bindings::new(),
    ///     }
    /// }
    /// # }
    /// # assert!(!NatsQueue { group: "workers".into() }.operation_bindings().is_empty());
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "asyncapi"))]
    /// # fn main() {}
    /// ```
    fn operation_bindings(&self) -> Bindings {
        Bindings::new()
    }

    #[cfg(feature = "asyncapi")]
    #[must_use]
    /// What this subscription adds to the messages that arrive on it.
    ///
    /// A Kafka record's key schema and where its schema id sits, a Pub/Sub ordering key. The
    /// rules of [`channel_bindings`](Self::channel_bindings) apply unchanged.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "asyncapi")]
    /// # fn main() -> Result<(), ruststream::asyncapi::BindingError> {
    /// use ruststream::asyncapi::{Binding, Bindings};
    /// use serde::Serialize;
    ///
    /// #[derive(Serialize)]
    /// struct KafkaMessage {
    ///     #[serde(rename = "schemaIdLocation")]
    ///     schema_id_location: &'static str,
    /// }
    ///
    /// # struct KafkaTopic;
    /// # impl KafkaTopic {
    /// fn message_bindings(&self) -> Bindings {
    ///     let body = KafkaMessage { schema_id_location: "payload" };
    ///     match Binding::new("kafka", "0.5.0", &body) {
    ///         Ok(binding) => Bindings::new().with(binding),
    ///         Err(_) => Bindings::new(),
    ///     }
    /// }
    /// # }
    /// # assert!(!KafkaTopic.message_bindings().is_empty());
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "asyncapi"))]
    /// # fn main() {}
    /// ```
    fn message_bindings(&self) -> Bindings {
        Bindings::new()
    }
}

/// A subscription descriptor that knows where a publish reaches it again.
///
/// The other half of [`AddressedCopies`]: a descriptor declaring that copy path, or
/// [`Counted`] over it, implements
/// this too, so the destination of a retry copy is a property of the descriptor's type
/// rather than an answer the runtime has to check at startup. A descriptor that cannot name
/// one destination declares [`NamedCopies`] instead and the mount site names it.
///
/// Answer with the name a publisher bound to the same broker uses to reach this
/// subscription again, resolving it against `connected` when only the live connection knows
/// it (a Pub/Sub subscription has to be looked up to learn its topic). Called once per
/// subscription at startup, never on the delivery path.
///
/// A `.to(name)` on the retry position overrides the answer. The generated document reports
/// such a name with a `send` operation; the answered address is the subscription's own
/// channel, which the document already carries.
/// [`conformance::harness::redelivery_address`](https://docs.rs/ruststream/latest/ruststream/conformance/retry/fn.redelivery_address.html)
/// holds the answer to its promise: a copy published there arrives at the subscription that
/// reported it, once per group, with its headers.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use ruststream::memory::{MemoryBroker, MemorySource};
/// use ruststream::{Broker, RedeliveryAddress, RedeliveryAddressed};
///
/// let connected = MemoryBroker::new().connect().await?;
/// let source = MemorySource::new("orders");
///
/// // The in-memory subject is both what a subscription reads and what a publish reaches.
/// assert_eq!(
///     source.redelivery_address(&connected).await?,
///     RedeliveryAddress::new("orders"),
/// );
/// # Ok(())
/// # }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` declares `Copies = AddressedCopies` but says no address",
    label = "no redelivery address for this descriptor on `{C}`",
    note = "a descriptor whose retry copies this process publishes to one destination \
                    implements `RedeliveryAddressed` beside `SubscriptionSource`; one that reads \
                    many destinations declares `Copies = NamedCopies` and lets the mount site name \
                    one"
)]
pub trait RedeliveryAddressed<C: ConnectedBroker>:
    SubscriptionSource<C, Copies: AddressesCopies>
{
    /// Where a publish reaches this subscription again.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectedBroker::Error`] when the broker has to be asked and the request
    /// fails.
    fn redelivery_address(
        &self,
        connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>>;
}

/// A [`Counted`] descriptor that says which of its values count their deliveries.
///
/// [`Copies`](SubscriptionSource::Copies) speaks for the descriptor type, and one type may have
/// modes that keep no count. So a `max_retries(..)` cap or a dead letter mounts over `Counted<..>`
/// only where the descriptor implements this trait, a descriptor with no modes included. A
/// registration that declares neither does not ask, and mounts without it.
///
/// A descriptor that wraps another implements it where the wrapped one does, and forwards the
/// answer.
///
/// The runtime asks at startup, before the subscription opens and before the declaration is
/// [taken into the descriptor](SubscriptionSource::declare_retry).
///
/// # Examples
///
/// A stream with two read modes, only one of which keeps a count:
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
#[diagnostic::on_unimplemented(
    message = "`{Self}` declares `Copies = Counted<..>` but does not say which of its modes count",
    label = "nothing says whether this value of the descriptor counts its deliveries",
    note = "implement `CountsDeliveries` beside `SubscriptionSource`: `uncounted` returns `None` \
            where this value counts, and `Some(why)` where it does not",
    note = "a descriptor that wraps another implements it and forwards the wrapped one's answer"
)]
pub trait CountsDeliveries<C: ConnectedBroker>: SubscriptionSource<C, Copies: CountedPath> {
    /// Why this value of the descriptor keeps no count of its deliveries, although
    /// [`Copies`](SubscriptionSource::Copies) is [`Counted`]; `None` where this value counts.
    ///
    /// The startup error of a cap above zero that nothing counts prints this text after `nothing
    /// counts the attempts.`, in place of the runtime's own advice about publishers and modes.
    /// Without a retry there is nothing to count, so neither `max_retries(0)` nor a lone dead
    /// letter prints it. So the text names the mode, why it keeps no count, and the way out. Where
    /// the subscription reads the payload alone ([`Bare`](crate::Bare)), no publisher helps: the
    /// way out is a mode the broker counts, or an envelope with headers, which the producers write
    /// too. Where the subscription reads headers and the copies leave through a publisher without
    /// them, it is a publisher that writes them, named with `.out_retry(policy)`. Write whole
    /// sentences, capitalized, without the final period. For such a value a retry header is the
    /// only source of the count left, and under `Bare` there is none.
    ///
    /// The runtime does not override a delay the broker offers. So in a mode this method names,
    /// either [`supports_nack_after`](crate::Settle::supports_nack_after) answers `false`, and the
    /// runtime publishes the delayed copy, or the delivery that comes back after
    /// [`nack_after`](crate::Settle::nack_after) carries `x-ruststream-retry-count` advanced by
    /// one. Otherwise a cap is never reached and the message circles.
    fn uncounted(&self) -> Option<&'static str>;
}

/// The name a deferred redelivery of one subscription is published to.
///
/// Reported by [`RedeliveryAddressed::redelivery_address`]. It is a publish destination, not a
/// subscription name: the two coincide on a NATS subject or a Kafka topic and differ wherever a
/// subscription is a resource of its own, so the runtime never substitutes one for the other.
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
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RedeliveryAddress(NameText);

impl RedeliveryAddress {
    /// The address a deferred copy is published under.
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
    /// /// A broker crate's topic descriptor: the topic it reads is also where a copy reaches it
    /// /// again, so this process publishes the copies and the descriptor knows where to.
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
    ///     async fn redelivery_address(
    ///         &self,
    ///         _connected: &C,
    ///     ) -> Result<RedeliveryAddress, C::Error> {
    ///         // A copy goes to the topic's retry companion, built from its name.
    ///         Ok(RedeliveryAddress::new(format!("{}.retry", self.name)))
    ///     }
    /// }
    /// ```
    #[must_use]
    pub fn new(name: impl Into<NameText>) -> Self {
        Self(name.into())
    }

    /// Borrows the address as a string.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::io;
    ///
    /// use ruststream::RedeliveryAddress;
    /// # struct Client;
    /// # impl Client {
    /// #     async fn write(&self, _topic: &str, _payload: &[u8]) -> io::Result<()> { Ok(()) }
    /// # }
    ///
    /// /// A broker crate's own redelivery: the copy goes where the descriptor said it reaches the
    /// /// subscription again.
    /// async fn send_copy(
    ///     client: &Client,
    ///     address: &RedeliveryAddress,
    ///     payload: &[u8],
    /// ) -> io::Result<()> {
    ///     client.write(address.as_str(), payload).await
    /// }
    /// ```
    #[must_use]
    pub fn as_str(&self) -> &str {
        name_str(&self.0)
    }

    /// The address as the text it was made from: a literal stays a borrowed `&'static str`.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::RedeliveryAddress;
    ///
    /// /// A broker crate keeps the address of a copy for as long as the subscription runs.
    /// fn kept(address: RedeliveryAddress) -> String {
    ///     String::from(&*address.into_text())
    /// }
    ///
    /// assert_eq!(kept(RedeliveryAddress::new("orders.retry")), "orders.retry");
    /// ```
    #[must_use]
    pub fn into_text(self) -> NameText {
        self.0
    }
}

impl fmt::Display for RedeliveryAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.as_ref())
    }
}
