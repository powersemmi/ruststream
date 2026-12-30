//! Optional capability traits implemented by brokers that support specific semantics.
//!
//! Brokers implement only the capabilities they natively support. Generic runtime code that
//! depends on a capability adds it as a bound, leaving brokers that do not support it free of
//! emulation cost.

use core::any::type_name;
use core::{error::Error as StdError, num::NonZeroUsize, time::Duration};

use thiserror::Error;

use crate::subscription::copy_path::Sealed as CopyPathDeclares;
use crate::{
    ConnectedBroker, CopyPath, DeclareRetryError, FromFramework, Headers, IncomingMessage,
    MaybeSend, MaybeSendSync, OutgoingFor, PayloadForm, PublishOutcome, Publisher,
    RetryDeclaration, Settle, Subscriber,
};

/// A subscriber that delivers messages in batches.
///
/// Every broker offers this: those that batch on the wire (`Kafka` polls, `JetStream` pull
/// consumers, `Redis` `XREADGROUP COUNT`) translate the batch size into their client's own
/// parameter, and those whose transport delivers one message at a time assemble batches on
/// the client through [`BufferedSubscriber`]. The batch a handler sees is exactly the
/// batch the broker delivered: the runtime never splits or merges one.
///
/// # Implementing it
///
/// The runtime lends the stream a [`BatchSlot`] to fill (see [`BatchStream::poll_fill`]) and takes
/// the batch out of it with [`BatchSlot::hand_over`], so the broker pushes each message into the
/// slot it is given and builds no container of its own.
///
/// The mount site names one number, the batch size, and the runtime passes it to
/// [`batches`](Self::batches) unchanged. Everything else about how a batch forms (a block
/// timeout, a consumer group, a prefetch window) is the broker's own vocabulary on its
/// subscription source, so a service writes the core's word first and the broker's after
/// it: `b.include(handler.batch(nonzero!(6)).block(Duration::from_secs(5)))`.
///
/// Put the capability on every subscriber a mount can reach. `#[subscriber("topic")]` opens
/// [`Subscribe::Subscriber`], so a `&[T]` body on that form asks for `BatchSubscriber`
/// there too; a crate that wires it onto its descriptor's subscriber alone leaves the
/// string-literal form failing to compile.
///
/// The implementing subscriber sets [`Subscriber::DELIVERS_BATCHES`] to `true`. The
/// [`Buffered`] adapter over such a subscriber does not build, so a service cannot buffer batches
/// a second time.
///
/// A transport that delivers one message at a time implements it anyway, through
/// [`BufferedSubscriber`]. The size is not the broker's to choose; the deadline that closes a partial
/// batch is. Expose it on the subscription descriptor (`.max_wait(..)`) and hand it to the
/// wrapper as the subscription opens: the wrapper's 10 ms default suits an in-process bus,
/// and the broker crates that sit behind a network round trip settle between 10 and 50 ms.
///
/// Declining the capability is legitimate where batching would break a guarantee the
/// transport carries. A `ZeroMQ` `ROUTER` answers each peer at its own address, while a
/// whole batch reaches its reply wiring with one context, so a batch's replies would all go
/// to one peer. A crate that declines says so in its docs: a `&[T]` body then does not
/// compile on that transport.
///
/// [`conformance::capabilities::batches`](https://docs.rs/ruststream/latest/ruststream/conformance/capabilities/fn.batches.html)
/// checks that the subscriber declares its batches and that a batch never comes back larger than
/// the size it was opened with. It is not
/// part of `harness::run_suite`: a crate calls it for this capability itself.
///
/// [`Buffered`]: https://docs.rs/ruststream/latest/ruststream/struct.Buffered.html
/// [`BufferedSubscriber`]: https://docs.rs/ruststream/latest/ruststream/struct.BufferedSubscriber.html
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not deliver messages in batches",
    label = "this subscription has no batching of its own",
    note = "a handler taking `&[T]` is handed whole batches: mount it on a subscription \
                    kind that batches. A broker whose transport has no native batches gives its \
                    subscriber this capability through the `Buffered` adapter (see \
                    `BatchSubscriber` and `Buffered`)"
)]
pub trait BatchSubscriber: Subscriber {
    /// Where one batch is collected: the slot the runtime lends [`batches`] to fill. The runtime
    /// allocates one per worker when the subscription starts and takes each batch out of it with
    /// [`BatchSlot::hand_over`], so a batch costs no allocation and no copy of its messages. A `Vec` of the subscriber's messages is a slot; a batch type of
    /// the broker's own implements [`BatchSlot`].
    ///
    /// [`batches`]: Self::batches
    type Batch: BatchSlot<Message = <Self as Subscriber>::Message>;

    /// Returns the stream that collects batches of at most `size` messages into the slots the
    /// runtime lends it.
    ///
    /// `size` is the one parameter the framework passes down: it comes from the registration's
    /// [`batch(n)`](https://docs.rs/ruststream/latest/ruststream/runtime/trait.SubscriberSettings.html#method.batch),
    /// which every batch handler names. Everything else about how batches are formed - a block
    /// timeout, a consumer group, a prefetch window - is the broker's own business, configured
    /// on its subscription source.
    ///
    /// A batch must never carry more than `size` messages; it may carry fewer (that is what a
    /// partial batch or a deadline is for). Implementations translate `size` into whatever
    /// their client already speaks (`XREADGROUP COUNT`, a pull batch size, a poll limit); one
    /// with no native batching wraps its subscriber in [`BufferedSubscriber`], which honours the
    /// size on the client.
    ///
    /// [`BufferedSubscriber`]: https://docs.rs/ruststream/latest/ruststream/struct.BufferedSubscriber.html
    ///
    /// # Cancel safety
    ///
    /// Same guarantees as [`Subscriber::stream`]: cancel-safe between polls.
    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = <Self as Subscriber>::Error> + MaybeSend + '_;
}

/// A subscriber whose position in a replayable log can be moved.
///
/// Implemented only by brokers whose transport can replay (`Kafka` seeks per partition,
/// `Redis` streams move a group cursor, file-backed logs seek by offset); brokers without a
/// replayable log simply do not implement it. [`Subscriber::stream`] borrows the subscriber
/// mutably for the life of the returned stream, and the runtime holds that stream for the
/// life of the service, so repositioning goes through a [`Seeker`] handle minted before the
/// stream is opened, the same way publishers are handed out at build time.
///
/// Positions belong to the broker: its crate declares the constructors (earliest, a
/// timestamp, an offset) on a position type of its own, and a position captured from a
/// delivery through [`Positioned::position`] pins the contract that seeking to it
/// redelivers that message. For a handler body to seek, the broker carries the delivery's
/// position and the subscription's seeker in its per-delivery context and publishes
/// [`ContextField`](crate::ContextField) keys for them; the batch forms take the seeker
/// from the batch context, which carries no position. The in-memory broker's
/// `MemoryContext`, with its `Position` and `SeekHandle` keys, is the model.
///
/// A seek is made from a handler while nothing else of the subscription is read, so it must not
/// wait for the reader. The suites of
/// [`conformance::capabilities`](https://docs.rs/ruststream/latest/ruststream/conformance/capabilities/index.html)
/// hold an implementation to that, `seeking_with_backlog` with a long backlog unread.
///
/// # Examples
///
/// ```
/// use ruststream::{Seekable, Seeker};
///
/// async fn rewind<S: Seekable>(
///     subscriber: &S,
///     to: <S::Seeker as Seeker>::Position,
/// ) -> Result<(), <S::Seeker as Seeker>::Error> {
///     subscriber.seeker().seek(to).await
/// }
/// ```
pub trait Seekable: Subscriber {
    /// The handle usable while this subscriber's stream is running.
    type Seeker: Seeker;

    /// Mints a handle for repositioning this subscription.
    fn seeker(&self) -> Self::Seeker;
}

/// A clonable handle that repositions one subscription, minted by [`Seekable::seeker`].
///
/// What one seek covers differs between brokers: a broker whose position lives on the
/// consumer instance (`Kafka`) moves that instance only, while a broker whose position is a
/// shared group cursor (`Redis` streams) moves the whole consumer group. Repositioning also
/// invalidates any acknowledgement bookkeeping the broker keeps for the subscription (a
/// contiguous-watermark commit tracker must reset). Broker implementations document both.
pub trait Seeker: Clone + MaybeSendSync + 'static {
    /// The broker's own position type (`Kafka` partition offsets, a `Redis` entry id, a byte
    /// offset), constructed by the broker crate or captured from a delivered message via
    /// [`Positioned::position`].
    type Position: Send;

    /// The error returned when the broker rejects the reposition.
    type Error: StdError + Send + Sync + 'static;

    /// Moves the subscription to `to`; subsequent deliveries resume from there.
    ///
    /// Once the returned future resolves, the subscription stands at the new position. Nothing from
    /// before it arrives, though a delivery held unsettled across the seek may come once more.
    /// Every record from the position on arrives. Some may arrive more than once and out of order.
    /// For a position captured from a delivered message the resume point is fixed by the
    /// [`Positioned`] contract: that message is delivered again. For a position built by a broker
    /// constructor (earliest, a timestamp) the resume point is defined by the broker's own position
    /// documentation.
    ///
    /// # Errors
    ///
    /// Returns `Self::Error` when the broker rejects the reposition or the transport fails.
    fn seek(&self, to: Self::Position)
    -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;
}

/// A delivered message that knows its own position in the broker's replayable log.
///
/// The captured half of the seek capability, next to broker-constructed positions:
/// [`position`](Self::position) returns a value [`Seeker::seek`] accepts, with pinned
/// semantics - seeking to it redelivers this exact message. Generic replay code and the
/// conformance suite rely on that contract; positions built by broker constructors keep
/// broker-documented semantics instead.
///
/// # Examples
///
/// ```
/// use ruststream::{Positioned, Seekable, Seeker};
///
/// async fn replay_from<S>(
///     subscriber: &S,
///     msg: &S::Message,
/// ) -> Result<(), <S::Seeker as Seeker>::Error>
/// where
///     S: Seekable,
///     S::Message: Positioned<Position = <S::Seeker as Seeker>::Position>,
/// {
///     subscriber.seeker().seek(msg.position()).await
/// }
/// ```
pub trait Positioned: IncomingMessage {
    /// The position type, matching the subscription's [`Seeker::Position`].
    type Position;

    /// Returns the position of this delivery; seeking to it redelivers this message.
    fn position(&self) -> Self::Position;
}

/// A publisher that supports broker-side transactions.
///
/// Implementations must guarantee that messages published between [`begin_transaction`] and
/// [`commit`] either all become visible to subscribers or none of them do.
///
/// Misuse is an error, never a silent no-op: a [`commit`] or [`abort`] with no open
/// transaction, and a [`begin_transaction`] while one is open, must return `Self::Error`. A
/// caller can therefore trust that `Ok` from `commit` means "an open transaction
/// committed", not "there was nothing to commit". The
/// [`conformance`](https://docs.rs/ruststream/latest/ruststream/conformance/index.html)
/// transactional suite checks these paths.
///
/// This is the borrowed kind of the two transaction capabilities: the handle carries at
/// most one broker-side transaction, and [`begin_transaction`] takes an exclusive claim on
/// it. Kafka-like brokers, whose client object holds exactly one transaction per producer,
/// implement only this kind. Brokers whose transactions are client buffers can additionally
/// implement [`OwnedTransactions`], the owned kind: every call there opens an independent
/// buffer-owning [`Transaction`] value, so concurrent transactions on one handle are legal.
///
/// [`begin_transaction`]: Self::begin_transaction
/// [`commit`]: Self::commit
/// [`abort`]: Self::abort
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not support broker-side transactions",
    note = "for an `Out<impl TransactionalPublisher, _>` slot, attach a policy whose live \
                    publisher is transactional (a transactional producer configuration)"
)]
pub trait TransactionalPublisher: Publisher {
    /// Begins a new transaction on this publisher.
    ///
    /// Messages published from the same publisher handle after this call are part of the
    /// transaction until [`commit`] or [`abort`] is called.
    ///
    /// # Errors
    ///
    /// Returns `Self::Error` when a transaction is already open on this handle (a second begin
    /// must not silently join or restart it), or when the broker refuses to start one. A
    /// rejected begin must leave an already-open transaction untouched.
    ///
    /// [`commit`]: Self::commit
    /// [`abort`]: Self::abort
    fn begin_transaction(&self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;

    /// Commits the active transaction, making all buffered messages visible atomically.
    ///
    /// # Errors
    ///
    /// Returns `Self::Error` when no transaction is open on this handle, or when the broker
    /// rejects the commit. After a failed commit the transaction is closed: the implementation
    /// discards or aborts the broker-side transaction rather than leaving it open, and a
    /// subsequent [`begin_transaction`](Self::begin_transaction) either starts a fresh
    /// transaction or returns an error - the handle must never wedge permanently. Messages of a
    /// failed transaction are lost to this handle; redelivery of the inputs, not resubmission
    /// of the buffer, is the recovery path.
    fn commit(&self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;

    /// Aborts the active transaction, discarding all buffered messages.
    ///
    /// # Errors
    ///
    /// Returns `Self::Error` when no transaction is open on this handle, or when the broker
    /// fails to abort.
    fn abort(&self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;
}

/// A client-buffered transaction that owns its buffer, opened by
/// [`OwnedTransactions::transaction`].
///
/// Each publish appends to the buffer; nothing is visible to subscribers until [`commit`]
/// flushes the whole buffer atomically, and [`abort`] discards it. Both settle the
/// transaction by consuming `self`, so a double commit, a commit after an abort, or a
/// publish after settling are compile errors, not runtime checks. Dropping an unsettled
/// transaction discards the buffer like an abort (destructors cannot run async work);
/// implementations log a warning.
///
/// This is the transaction value of the owned kind; see [`OwnedTransactions`] for the
/// contrast with the borrowed [`TransactionalPublisher`] kind.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "orders.settled")]
/// struct Settled {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "audit")]
/// struct Audited {
///     id: u64,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Settled, Audited)]
/// struct Ledger;
///
/// /// Both messages become visible at the commit, or neither does.
/// #[subscriber("orders")]
/// async fn settle(
///     order: &Order,
///     Out(ledger): Out<impl OwnedTransactions, Ledger>,
/// ) -> HandlerOutcome {
///     let Ok(mut txn) = ledger.transaction().await else {
///         return HandlerOutcome::retry();
///     };
///     if txn.message(&Settled { id: order.id }).publish().await.is_err()
///         || txn.message(&Audited { id: order.id }).publish().await.is_err()
///         || txn.commit().await.is_err()
///     {
///         return HandlerOutcome::retry();
///     }
///     HandlerOutcome::ack()
/// }
/// # }
/// # fn main() {}
/// ```
///
/// [`commit`]: Self::commit
/// [`abort`]: Self::abort
#[must_use = "a transaction does nothing until settled with commit() or abort()"]
pub trait Transaction: MaybeSend {
    /// How this transaction consumes the payload: [`Lend`] where it reads the bytes into a
    /// frame of its own, [`Take`] where the buffer it holds until the commit keeps them.
    ///
    /// A type of its own, for the reason [`Options`](Self::Options) is one: a transaction is a
    /// publish surface of its own, and a client buffer keeps what the direct publish may only
    /// read. See [`Publisher::Payload`](crate::Publisher::Payload).
    ///
    /// [`Lend`]: crate::Lend
    /// [`Take`]: crate::Take
    type Payload: PayloadForm;

    /// The error type returned by transaction operations.
    type Error: StdError + Send + Sync + 'static;

    /// The broker's per-message settings inside this transaction: a type of its own, because a
    /// transaction is a publish surface of its own and may honour a different set of settings
    /// than the publisher it was opened from. Most brokers name the publisher's type here.
    ///
    /// See [`Publisher::Options`], including why the type is `Clone + 'static`. A transaction
    /// with no per-message setting writes `type Options = ();`.
    ///
    /// [`Publisher::Options`]: crate::Publisher::Options
    type Options: Clone + Send + Sync + 'static;

    /// Publishes `msg` into the transaction, past the message builder.
    ///
    /// A service publishes with `transaction.message(&value).publish()`. A broker implements
    /// [`send`](Self::send); each of the two calls the other by default, so a transaction written
    /// with this method works the same.
    ///
    /// # Errors
    ///
    /// As [`send`](Self::send).
    #[deprecated(
        since = "0.8.1",
        note = "publish through the message builder: `transaction.message(&value).publish()`; a \
                broker implements `send`"
    )]
    fn publish<'msg>(
        &mut self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
    ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Self::Payload>> + MaybeSend {
        // An async block, so that a transaction with neither method is refused by the build at
        // this line, instead of a call that never ends.
        async move {
            self.send(msg, options, FromFramework::__VALUE).await // implement `send`: this transaction has neither `send` nor `publish`
        }
    }

    /// Sends `msg` into the transaction, buffered and not visible before
    /// [`commit`](Self::commit): the method a broker implements.
    ///
    /// The transaction-side twin of [`Publisher::send`], reached the same way: a service
    /// publishes through the message builder of the transaction, and the builder calls this
    /// method with the [`FromFramework`] only the framework makes. A layer over another
    /// transaction passes on the one it was given.
    ///
    /// A failed send does not settle the transaction; the caller decides between retrying
    /// and [`abort`](Self::abort). `options` is what the call site adjusted, and `None` where
    /// nothing did.
    ///
    /// # Errors
    ///
    /// Returns a [`PublishMessageError`](crate::PublishMessageError) over [`Self::Error`] when the message cannot be
    /// buffered, with the message it did not take. For a pure client buffer this is
    /// infallible in practice; implementations that stage broker-side state may reject here.
    fn send<'msg>(
        &mut self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Self::Payload>> + MaybeSend {
        let _ = by;
        // The crates that implement `publish` are the subject of this default.
        #[allow(deprecated)]
        self.publish(msg, options)
    }

    /// Commits the transaction: the whole buffer becomes visible atomically, in publish order.
    ///
    /// # Errors
    ///
    /// Returns [`Self::Error`] when the flush fails. A failed commit has still consumed the
    /// transaction and its buffer is lost; redelivery of the inputs, not resubmission of the
    /// buffer, is the recovery path (the same rule as [`TransactionalPublisher::commit`]).
    fn commit(self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;

    /// Aborts the transaction, discarding the buffer.
    ///
    /// # Errors
    ///
    /// Returns [`Self::Error`] when the implementation fails to discard staged broker-side
    /// state; for a pure client buffer this is infallible in practice.
    fn abort(self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;

    /// The headers this transaction contributes to every message published through the publish
    /// builder, underneath whatever the call site names.
    ///
    /// The transaction-side twin of [`Publisher::base_headers`], with the same default (`None`)
    /// and the same precedence: the call site wins over the transaction, the transaction wins
    /// over nothing. A transaction opened from a handle that carries an argument passes that
    /// argument on here, so a publish behaves the same inside a transaction as outside one.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{FromFramework, Headers, OutgoingFor, PublishOutcome, Transaction};
    ///
    /// struct Tagged<T>(T, Headers);
    ///
    /// impl<T: Transaction> Transaction for Tagged<T> {
    ///     type Payload = T::Payload;
    ///     type Error = T::Error;
    ///     type Options = T::Options;
    ///
    ///     async fn send<'msg>(
    ///         &mut self,
    ///         msg: OutgoingFor<'msg, Self::Payload>,
    ///         options: Option<&Self::Options>,
    ///         by: FromFramework,
    ///     ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
    ///         self.0.send(msg, options, by).await
    ///     }
    ///
    ///     async fn commit(self) -> Result<(), Self::Error> {
    ///         self.0.commit().await
    ///     }
    ///
    ///     async fn abort(self) -> Result<(), Self::Error> {
    ///         self.0.abort().await
    ///     }
    ///
    ///     fn base_headers(&self) -> Option<&Headers> {
    ///         Some(&self.1)
    ///     }
    /// }
    ///
    /// async fn settle<T: Transaction>(txn: T) -> Result<(), T::Error> {
    ///     let base = [("tenant", "acme")].into_iter().collect();
    ///     Tagged(txn, base).commit().await
    /// }
    /// ```
    ///
    /// [`Publisher::base_headers`]: crate::Publisher::base_headers
    fn base_headers(&self) -> Option<&Headers> {
        None
    }
}

/// A publisher that opens caller-owned, client-buffered transactions.
///
/// This is the owned kind of the two transaction capabilities, the counterpart of the
/// borrowed [`TransactionalPublisher`]:
///
/// * owned (this trait): every [`transaction`](Self::transaction) call opens its own
///   independent transaction, and the returned [`Transaction`] value owns the buffer.
///   Double-begin is unrepresentable - there is no shared "the transaction" to collide on -
///   and concurrent transactions on one handle are legal.
/// * borrowed ([`TransactionalPublisher`]): the handle carries the broker's single
///   transaction and a begin claims it exclusively, so a second begin while one is open
///   errors.
///
/// Implement it when the broker's transactions are client buffers flushed at commit (an
/// AMQP confirms buffer, a Redis pipeline, the in-memory broker). Kafka-like brokers, whose
/// client object holds exactly one transaction per producer, implement only the borrowed
/// kind.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::OwnedTransactions;
/// use ruststream::prelude::*;
/// use serde::Serialize;
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "orders")]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "audit")]
/// struct Entry {
///     order: u64,
/// }
///
/// async fn dual_write<P: OwnedTransactions>(
///     publisher: &P,
/// ) -> Result<(), Box<dyn std::error::Error>> {
///     let mut orders = publisher.owned_transaction().await?;
///     let mut audit = publisher.owned_transaction().await?; // concurrent with `orders`
///     orders.message(&Order { id: 7 }).publish().await?;
///     audit.message(&Entry { order: 7 }).publish().await?;
///     orders.commit().await?;
///     audit.commit().await?;
///     Ok(())
/// }
/// # }
/// # fn main() {}
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not open caller-owned transactions",
    note = "for an `Out<impl OwnedTransactions, _>` slot, attach a policy whose live \
                    publisher buffers client-side transactions; Kafka-like brokers offer only the \
                    borrowed `TransactionalPublisher` kind"
)]
pub trait OwnedTransactions: Publisher {
    /// The buffer-owning transaction opened by [`transaction`](Self::transaction).
    type Transaction: Transaction;

    /// Opens a new transaction owned by the returned value.
    ///
    /// Every call opens its own independent transaction: settling one never affects another,
    /// and the handle keeps publishing directly while any number of
    /// them are open.
    ///
    /// # Errors
    ///
    /// Returns [`Publisher::Error`] when the broker refuses to open a transaction; pure
    /// client-buffer implementations are infallible in practice.
    fn transaction(
        &self,
    ) -> impl Future<Output = Result<Self::Transaction, Self::Error>> + MaybeSend;
}

/// A publisher that sends a request and hands back what waits for its response.
///
/// Implemented by a broker that correlates a response with its request: a `NATS` inbox, an
/// exclusive reply queue, a dealer socket. A service sends one through the message builder
/// (`pricing.message(&request).request()`), on a slot bounded `Out<impl Requester, Marker>`.
///
/// [`send_request`](Self::send_request) resolves once the request is sent, and the value it
/// gives back holds everything the response needs: whatever receives it, and when to stop waiting.
/// A response that comes before anybody waits is kept there. Dropping the value gives the response
/// up, and the broker releases what it held for it.
///
/// A broker implements the trait without its parameter. The parameter is what a handler says about
/// the codec its responses are read with: `Out<impl Requester, _>` leaves it to the mount site
/// ([`Mounted`]), and `Out<impl Requester<Registry>, _>` names it, so a mount site that reads the
/// responses with another codec does not compile. A response whose variants the codec tells apart
/// is read that way.
///
/// # Examples
///
/// A broker whose client opens an inbox per request:
///
/// ```
/// # mod client {
/// #     use std::io;
/// #     use ruststream::{AckError, Headers, IncomingMessage, Settle};
/// #     #[derive(Clone)]
/// #     pub struct Client;
/// #     pub struct Inbox;
/// #     pub struct Delivery(Headers);
/// #     impl Client {
/// #         pub async fn open_inbox(&self) -> io::Result<Inbox> { Ok(Inbox) }
/// #         pub async fn write(&self, _: &str, _: &[u8], _: Option<&Inbox>) -> io::Result<()> { Ok(()) }
/// #     }
/// #     impl Inbox {
/// #         pub async fn next(&mut self) -> io::Result<Delivery> { Ok(Delivery(Headers::new())) }
/// #     }
/// #     impl IncomingMessage for Delivery {
/// #         fn payload(&self) -> &[u8] { b"" }
/// #         fn headers(&self) -> &Headers { &self.0 }
/// #     }
/// #     impl Settle for Delivery {
/// #         async fn ack(self) -> Result<(), AckError> { Ok(()) }
/// #         async fn nack(self, _requeue: bool) -> Result<(), AckError> { Ok(()) }
/// #     }
/// # }
/// # use client::{Client, Delivery, Inbox};
/// use std::io;
/// use std::time::Duration;
///
/// use ruststream::{
///     FromFramework, Lend, NoResponse, OutgoingMessage, PendingResponse, PublishMessageError,
///     PublishOutcome, Publisher, Requester,
/// };
/// use tokio::time::{Instant, timeout_at};
///
/// #[derive(Clone)]
/// struct InboxPublisher {
///     client: Client,
///     /// What the policy says about how long to wait.
///     timeout: Duration,
/// }
///
/// impl Publisher for InboxPublisher {
///     type Payload = Lend;
///     type Error = io::Error;
///     type Options = ();
///
///     async fn send<'msg>(
///         &self,
///         msg: OutgoingMessage<'msg, &'msg [u8]>,
///         _options: Option<&()>,
///         _by: FromFramework,
///     ) -> PublishOutcome<'msg, io::Error, Lend> {
///         let written = self.client.write(msg.name(), msg.payload(), None).await;
///         written.map_err(|error| PublishMessageError::with_message(error, msg))
///     }
/// }
///
/// /// The inbox the response comes to; dropping it closes the inbox.
/// struct PendingInbox {
///     inbox: Inbox,
///     until: Instant,
/// }
///
/// impl PendingResponse for PendingInbox {
///     type Response = Delivery;
///     type Error = io::Error;
///
///     async fn wait(mut self) -> Result<Delivery, NoResponse<io::Error>> {
///         match timeout_at(self.until, self.inbox.next()).await {
///             Ok(response) => response.map_err(NoResponse::Failed),
///             Err(_) => Err(NoResponse::TimedOut),
///         }
///     }
///
///     fn time_left(&self) -> Duration {
///         self.until.saturating_duration_since(Instant::now())
///     }
/// }
///
/// impl Requester for InboxPublisher {
///     type Pending = PendingInbox;
///
///     async fn send_request(
///         &self,
///         msg: OutgoingMessage<'_, &[u8]>,
///         _options: Option<&()>,
///         timeout: Option<Duration>,
///         _by: FromFramework,
///     ) -> Result<PendingInbox, io::Error> {
///         let inbox = self.client.open_inbox().await?;
///         self.client.write(msg.name(), msg.payload(), Some(&inbox)).await?;
///         // The time counts from the sending, however late the service starts to wait.
///         let until = Instant::now() + timeout.unwrap_or(self.timeout);
///         Ok(PendingInbox { inbox, until })
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot send a request: it is not a `Requester`",
    note = "`.request()` needs a publisher that correlates a response with its request: bound the \
            slot `Out<impl Requester, _>`, and attach a policy whose live publisher is one"
)]
pub trait Requester<ResponseCodec = Mounted>: Publisher {
    /// What waits for the response to one request.
    ///
    /// It borrows nothing from the publisher, so a service may hand a sent request to a task of
    /// its own.
    type Pending: PendingResponse<Error = Self::Error> + 'static;

    /// Sends `msg` as a request, and gives back what waits for its response.
    ///
    /// The message is the request as the builder and the transforms left it, and `options` is
    /// what the call site adjusted, as in [`Publisher::send`]. `timeout` is what the call site
    /// said about how long to wait, and `None` leaves it to the policy; either way the time counts
    /// from the sending.
    ///
    /// # Cancel safety
    ///
    /// As [`Publisher::send`]: dropping the future may leave the request sent, and its response is
    /// then nobody's.
    ///
    /// # Errors
    ///
    /// Returns [`Publisher::Error`] when the broker did not take the request.
    fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
        by: FromFramework,
    ) -> impl Future<Output = Result<Self::Pending, Self::Error>> + MaybeSend;
}

/// The codec the mount site reads the responses with, whichever that is: what [`Requester`] says
/// about it unless a handler names one.
///
/// # Examples
///
/// See [`Requester`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Mounted;

/// What waits for the response to a request that is sent, as [`Requester::send_request`] gives it
/// back.
///
/// It owns whatever receives the response, so a response that comes before [`wait`](Self::wait) is
/// called is kept. Dropping it gives the response up.
///
/// # Examples
///
/// See [`Requester`].
pub trait PendingResponse: MaybeSend {
    /// The response, as the broker delivers it. The framework decodes it and settles it.
    type Response: Settle;

    /// The broker's error.
    type Error: StdError + Send + Sync + 'static;

    /// Waits for the response until the time the request was given runs out.
    ///
    /// A response that is already here is returned even when that time has passed.
    ///
    /// A shutdown of the broker ends at once a wait that has no response yet, whether it is under
    /// way or begins afterwards: it reports [`NoResponse::Failed`], never
    /// [`NoResponse::TimedOut`].
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives the response up, as dropping the value does.
    ///
    /// # Errors
    ///
    /// Returns [`NoResponse::TimedOut`] when no response came in time, and [`NoResponse::Failed`]
    /// when the broker failed before it came.
    fn wait(
        self,
    ) -> impl Future<Output = Result<Self::Response, NoResponse<Self::Error>>> + MaybeSend;

    /// How much longer the request waits, and zero once its time has run out.
    ///
    /// The test harness reads it when the request is sent: a request without a response keeps a
    /// test's reaction open for this long and no longer, so a test that never reads the response
    /// still ends.
    fn time_left(&self) -> Duration;
}

/// Why a request that was sent has no response: what [`PendingResponse::wait`] reports.
///
/// # Examples
///
/// See [`Requester`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum NoResponse<E> {
    /// No response came in time.
    #[error("no response came in time")]
    TimedOut,
    /// The broker failed while the request waited for its response.
    #[error("the broker failed before a response came: {0}")]
    Failed(#[source] E),
}

/// A publisher that sends a request and waits for its response in one call.
///
/// [`Requester`] takes its place: it separates the sending from the waiting, and a service
/// reaches it through the message builder.
#[deprecated(
    since = "0.8.1",
    note = "a service sends a request with `publisher.message(&request).request()`, on a slot \
            bounded `Out<impl Requester, _>`; a broker implements `Requester`"
)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not support request / reply messaging",
    note = "for an `Out<impl RequestReply, _>` slot, attach a policy whose live publisher \
                    correlates replies natively (NATS-style); Kafka and classic queues do not"
)]
pub trait RequestReply: Publisher {
    /// The reply message type.
    type Reply: Settle;

    /// Publishes `msg` and awaits a single correlated reply, or fails after `timeout`.
    ///
    /// # Errors
    ///
    /// Returns `Self::Error` when the broker rejects the publish, the reply times out, or
    /// the underlying transport fails before a reply arrives.
    fn request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        timeout: Duration,
    ) -> impl Future<Output = Result<Self::Reply, Self::Error>> + MaybeSend;
}

/// Messages or publishers that carry a routing key for broker-side partitioning.
///
/// Implemented by message types whose broker assigns partitions / shards based on a key
/// (`Kafka`, `NATS` partitioned streams), so code that holds the concrete type can read the key
/// through a named capability. The runtime places no bound on this trait: keyed dispatch
/// (`workers(n, by_key)`) reads [`IncomingMessage::partition_key`], which a delivery that
/// implements this trait overrides to return the same key.
///
/// A broker's prelude leaves this trait out of its manifest: its method shares a name with the
/// defaulted [`IncomingMessage::partition_key`], which is the one the runtime reads, and a service
/// that needs this trait imports it explicitly.
pub trait Partitioned {
    /// Returns the partition key for this item, or `None` if the broker should pick a partition.
    fn partition_key(&self) -> Option<&[u8]>;
}

/// A connected broker whose subscriptions are fully determined by a name string.
///
/// A broker implements this when a name alone identifies one of its subscriptions: it maps
/// the name onto the subscription kind it treats as its default (a `NATS` core subject, a
/// `Redis` stream). Whatever that kind needs beyond a name, such as a consumer group or a
/// durable subscription name, is configured once on the broker itself; a broker left
/// without that setting rejects the subscription with an error naming the fix rather than
/// inventing a default. Kinds outside that default are described with a broker-specific
/// [`SubscriptionSource`](crate::SubscriptionSource) instead.
///
/// Implemented on the [`ConnectedBroker`](crate::ConnectedBroker) form: a subscription
/// needs a live connection. `#[subscriber("orders")]` and every mount by a bare name
/// subscribe through it, so opening the subscription and saying where a publish reaches it
/// (the [`Copies`](Self::Copies) answer) is all a broker writes for that form; the
/// in-memory broker's implementation is the reference.
///
/// # Examples
///
/// ```
/// use ruststream::Subscribe;
///
/// async fn open<C: Subscribe>(connected: &C) -> Result<C::Subscriber, C::Error> {
///     connected.subscribe("orders").await
/// }
/// ```
pub trait Subscribe: ConnectedBroker {
    /// The subscriber type opened by a by-name subscription.
    type Subscriber: Subscriber;

    /// Who publishes the copies a retry of a by-name subscription is made of, and who names
    /// where they go. This is what the [`Name`](crate::Name) source reports, so it decides how
    /// `#[subscriber("orders")]` retries on this broker.
    ///
    /// Answer [`AddressedCopies`](crate::AddressedCopies) where a publish under a subscribe
    /// name reaches the subscription opened by it - a subject, a topic, a stream, a queue name
    /// usually is both ends - and the name itself is then the address. Answer
    /// [`NamedCopies`](crate::NamedCopies) where it is not: an MQTT filter and a wildcard
    /// subject read many destinations and name none, so the mount site names one. Answer
    /// [`BrokerMoves`](crate::BrokerMoves) where the broker moves a spent delivery itself.
    type Copies: CopyPath;

    /// Opens a subscription to `name`, producing this broker's
    /// [`Subscriber`](Self::Subscriber).
    ///
    /// # Errors
    ///
    /// Returns [`ConnectedBroker::Error`](crate::ConnectedBroker::Error) when the broker
    /// rejects the subscription or the transport fails.
    fn subscribe(&self, name: &str) -> impl Future<Output = Result<Self::Subscriber, Self::Error>>;

    /// Takes what a registration mounted by a bare name declared about its retries, before the
    /// subscription opens.
    ///
    /// Called once per registration whose source is the [`Name`](crate::Name) one, with what
    /// the mount site declared with `max_attempts(..)` and `dead_letter(..)`, at the point a
    /// descriptor is handed the same through
    /// [`SubscriptionSource::declare_retry`](crate::SubscriptionSource::declare_retry). A
    /// broker that applies a delivery limit and a dead-letter destination itself maps them onto
    /// the subscription `name` opens - a Pub/Sub dead-letter policy, an SQS redrive policy, a
    /// Pulsar `DeadLetterPolicy` - and only when both are declared, because a native
    /// dead-letter policy needs the limit and the address together.
    ///
    /// The default accepts a registration that declared nothing, and accepts any declaration
    /// where [`Copies`](Self::Copies) says this process publishes the copies: the runtime
    /// applies the cap and the destination there. On a [`BrokerMoves`](crate::BrokerMoves)
    /// broker it refuses a non-empty one, because nothing in this process would apply it and a
    /// bare name carries nowhere else to declare it.
    ///
    /// # Errors
    ///
    /// Returns [`DeclareRetryError::Unsupported`] from the default on a
    /// [`BrokerMoves`](crate::BrokerMoves) broker, and [`DeclareRetryError::Broker`] where an
    /// implementation of your own rejects the declaration. Either fails the registration at
    /// startup.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{DeclareRetryError, RetryDeclaration, Subscribe, nonzero};
    ///
    /// fn cap<C: Subscribe>(connected: &C) -> Result<(), DeclareRetryError> {
    ///     let declared = RetryDeclaration::new()
    ///         .with_max_attempts(nonzero!(5u32))
    ///         .with_dead_letter("orders.dead");
    ///     connected.declare_retry("orders", &declared)?;
    ///     Ok(())
    /// }
    /// ```
    fn declare_retry(
        &self,
        name: &str,
        declaration: &RetryDeclaration,
    ) -> Result<(), DeclareRetryError> {
        let _ = name;
        if declaration.declares_nothing() {
            return Ok(());
        }
        // Which arm this is comes from the copy-path type, at compile time. What cannot be
        // settled there is the name: a bare-name registration carries no descriptor for the
        // mount site to read an answer off, so a declaration this broker maps nowhere is
        // refused at startup.
        <Self::Copies as CopyPathDeclares>::declared_by_name(type_name::<Self>())
    }
}

mod batch;
mod carries;
#[cfg(feature = "alloc")]
mod server;

pub use batch::{BATCH_CAPACITY, BatchSlot, BatchStream, BatchVec};
pub use carries::{Carries, CarriesBatch};
#[cfg(feature = "alloc")]
pub use server::{ApiKeyLocation, DescribeServer, HttpApiKeyLocation, SecurityScheme, ServerSpec};
