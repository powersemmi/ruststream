//! The carried lane's suites: a delivery lends the value that was published, a copy made from
//! its payload and headers lends it again wherever the runtime publishes copies, a delivery
//! without one lends none, and a batch lends its values in the order it yields its deliveries,
//! the deliveries without one last.

use std::fmt;
use std::num::NonZeroUsize;
use std::slice;
use std::time::Duration;

use futures::{Stream, StreamExt};
use tokio::time::timeout;

use super::slots::Handed;
use super::{
    DEFAULT_TIMEOUT, REDELIVERY_TIMEOUT, SubscriberMessage, ack_or_unsupported, expect_within,
    nack_requeue, within,
};
use crate::helpers::unique_subject;
use crate::lifecycle::shutdown_within;
use ruststream_core::{
    AckError, AddressedCopies, BatchSlot, BatchSubscriber, BrokerMoves, Carries, CarriesBatch,
    Connected, CopyPath, FromFramework, NamedCopies, OutgoingMessage, Publisher, SendBroker,
    Settle, Subscriber, SubscriptionSource,
};

/// How many rounds the batch suite gives the broker to put two waiting values in one batch.
const ROUNDS: usize = 5;

/// The batch size the batch suite opens its subscription with: room for every value it
/// publishes at once.
const BATCH: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// The copy check a descriptor's copy path owes the carried suites.
///
/// The two paths this process publishes on owe it, because there the runtime makes a retry copy
/// or a dead letter from a delivery's payload and headers; [`BrokerMoves`] owes none, because the
/// broker moves the delivery itself. Machinery; never named directly.
#[doc(hidden)]
pub trait CopyPathCheck {
    /// The check, or `None` where this process publishes no copy for the subscription.
    fn copy_check<Check>(check: Check) -> Option<Check>;
}

impl CopyPathCheck for AddressedCopies {
    fn copy_check<Check>(check: Check) -> Option<Check> {
        Some(check)
    }
}

impl CopyPathCheck for NamedCopies {
    fn copy_check<Check>(check: Check) -> Option<Check> {
        Some(check)
    }
}

impl CopyPathCheck for BrokerMoves {
    fn copy_check<Check>(_check: Check) -> Option<Check> {
        None
    }
}

/// Verifies the [`Carries`] contract: a delivery lends the value that was published, a copy the
/// runtime publishes of it lends that value again, and a delivery without one lends none.
///
/// The suite opens a subscription from `make_source(subject)`, publishes each of `values` through
/// `publish`, and reads them back: every delivery lends one of them, each exactly once. Order is
/// not part of the claim.
///
/// Where the runtime publishes the subscription's copies (the descriptor declares
/// [`AddressedCopies`] or [`NamedCopies`]), the suite then copies one delivery the way the runtime
/// copies a delivery it retries or sends to a dead letter: its payload and headers, published to
/// the same subject through the publisher `make_publisher` builds. The copy must lend the value
/// the delivery lent, so a delivery's payload holds the message's bytes, from which the broker
/// reads the value again. On a [`BrokerMoves`] descriptor the broker moves a spent delivery itself
/// and the runtime publishes no copy of it, so the suite copies nothing there and leaves
/// `make_publisher` unused.
///
/// Last, it makes one delivery whose value is gone through `publish_without_value` (a claimed id
/// whose row was deleted) and expects that delivery to lend nothing: the runtime settles it by
/// the subscription's decode-failure policy, and a value lent in its place would reach a handler
/// as if it were real. The suite drops it with `nack(false)`, the way that policy's default does;
/// a transport with no settlement answers [`AckError::Unsupported`], which passes.
///
/// `values` holds at least two distinct values, so a delivery that lends one value twice shows.
///
/// # Examples
///
/// A subscription that reads each delivery of the in-memory broker as a row, the way a database
/// driver reads a row; a broker crate runs the suite with its own descriptor and publisher.
///
/// ```no_run
/// # mod demo {
/// # use std::future::Future;
/// # use futures::{Stream, StreamExt};
/// # use ruststream::memory::{ConnectedMemoryBroker, MemoryError, MemoryMessage, MemorySubscriber};
/// # use ruststream::{AckError, Carries, HeaderMap, IncomingMessage, NamedCopies, Settle, Subscribe, PublishMessageError};
/// # use ruststream::{Subscriber, SubscriptionSource};
/// # #[derive(Debug, Clone, PartialEq)]
/// # pub struct Row(pub String);
/// # pub struct Rows(pub String);
/// # pub struct RowSubscriber(MemorySubscriber);
/// # pub struct RowDelivery(MemoryMessage, Option<Row>);
/// # impl SubscriptionSource<ConnectedMemoryBroker> for Rows {
/// #     type Subscriber = RowSubscriber;
/// #     type Copies = NamedCopies;
/// #     fn name(&self) -> &str { &self.0 }
/// #     async fn subscribe(self, c: &ConnectedMemoryBroker) -> Result<RowSubscriber, MemoryError> {
/// #         Ok(RowSubscriber(Subscribe::subscribe(c, &self.0).await?))
/// #     }
/// # }
/// # impl Subscriber for RowSubscriber {
/// #     type Message = RowDelivery;
/// #     type Error = std::convert::Infallible;
/// #     fn stream(&mut self) -> impl Stream<Item = Result<RowDelivery, Self::Error>> + Send + '_ {
/// #         self.0.stream().map(|one| one.map(|msg| {
/// #             let row = std::str::from_utf8(msg.payload()).ok()
/// #                 .filter(|text| *text != "gone").map(|text| Row(text.to_owned()));
/// #             RowDelivery(msg, row)
/// #         }))
/// #     }
/// # }
/// # impl Carries<Row> for RowDelivery {
/// #     fn carried(&self) -> Option<&Row> { self.1.as_ref() }
/// # }
/// # impl IncomingMessage for RowDelivery {
/// #     fn payload(&self) -> &[u8] { self.0.payload() }
/// #     fn headers(&self) -> &HeaderMap { self.0.headers() }
/// # }
/// #
/// # impl Settle for RowDelivery {
/// #     fn ack(self) -> impl Future<Output = Result<(), AckError>> + Send { self.0.ack() }
/// #     fn nack(self, r: bool) -> impl Future<Output = Result<(), AckError>> + Send {
/// #         self.0.nack(r)
/// #     }
/// # }
/// use ruststream::conformance::capabilities;
/// use ruststream::memory::MemoryBroker;
/// use ruststream::runtime::{PublishError, PublishExt};
/// use ruststream::{Outgoing, Serialized};
///
/// /// The bytes a row is published as.
/// #[derive(Outgoing, Serialized)]
/// struct Written(Vec<u8>);
///
/// pub async fn rows_conform() {
///     capabilities::carries(
///         MemoryBroker::new,
///         |name| Rows(name.to_owned()),
///         ConnectedMemoryBroker::publisher,
///         async |connected: &ConnectedMemoryBroker, subject: &str, row: &Row| {
///             let written = Written(row.0.clone().into_bytes());
///             connected.publisher().message(&written).to(subject).publish().await
///         },
///         async |connected: &ConnectedMemoryBroker, subject: &str| {
///             let written = Written(b"gone".to_vec());
///             connected.publisher().message(&written).to(subject).publish().await
///         },
///         &[Row("ann".to_owned()), Row("bob".to_owned())],
///     )
///     .await;
/// }
/// # }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if any step violates the contract, or when `values` holds
/// fewer than two distinct values.
// A check is awaited on the test's own task and never spawned, so the caller's factories and
// values need not be `Send` or `Sync`.
#[allow(clippy::future_not_send)]
pub async fn carries<
    B,
    Value,
    MkBroker,
    Src,
    MkSrc,
    Pub,
    MkPub,
    Publish,
    PublishError,
    Gone,
    GoneError,
>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_publisher: MkPub,
    publish: Publish,
    publish_without_value: Gone,
    values: &[Value],
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: SubscriptionSource<Connected<B>> + Send,
    Src::Subscriber: Send,
    <Src::Copies as CopyPath>::Path: CopyPathCheck,
    SubscriberMessage<Src::Subscriber>: Carries<Value>,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
    Publish: AsyncFn(&Connected<B>, &str, &Value) -> Result<(), PublishError>,
    PublishError: fmt::Debug,
    Gone: AsyncFn(&Connected<B>, &str) -> Result<(), GoneError>,
    GoneError: fmt::Debug,
    Value: PartialEq + fmt::Debug,
{
    const LABEL: &str = "carries";
    assert!(
        distinct_pair(values).is_some(),
        "{LABEL}: pass at least two distinct values, so a delivery lending one twice shows",
    );

    let subject = unique_subject("conformance.carries");
    let connected = within(make_broker().connect(), "carries: connect")
        .await
        .expect("broker must connect");
    let mut subscriber = within(
        make_source(&subject).subscribe(&connected),
        "carries: subscribe",
    )
    .await
    .expect("subscription must open after connect");

    for value in values {
        within(publish(&connected, &subject, value), "carries: a publish")
            .await
            .expect("publishing a value failed");
    }
    let mut stream = std::pin::pin!(subscriber.stream());
    let mut unseen: Vec<&Value> = values.iter().collect();
    for _ in values {
        let msg = expect_within(
            &mut stream,
            DEFAULT_TIMEOUT,
            LABEL,
            "every published value must arrive",
        )
        .await;
        let lent = msg.carried().unwrap_or_else(|| {
            panic!("{LABEL}: a delivery of a published value must lend it, and it lent none")
        });
        take_published(&mut unseen, lent, LABEL);
        ack_or_unsupported(msg, LABEL).await;
    }

    let copy = a_copy_lends_the_value(
        &connected,
        &make_publisher,
        &publish,
        &mut stream,
        &subject,
        &values[0],
    );
    if let Some(copy) = <<Src::Copies as CopyPath>::Path as CopyPathCheck>::copy_check(copy) {
        copy.await;
    }

    within(
        publish_without_value(&connected, &subject),
        "carries: publishing a delivery without a value",
    )
    .await
    .expect("making a delivery without a value failed");
    let msg = expect_within(
        &mut stream,
        DEFAULT_TIMEOUT,
        LABEL,
        "the delivery without a value must arrive",
    )
    .await;
    if let Some(lent) = msg.carried() {
        panic!(
            "{LABEL}: a delivery without a value must lend none, so the runtime settles it by \
             the decode-failure policy; it lent {lent:?}, which a handler would take for real",
        );
    }
    drop_unread(msg, LABEL).await;

    shutdown_within(connected, LABEL).await;
}

/// Verifies the [`CarriesBatch`] contract: a batch lends one value per delivery, in the order it
/// yields its deliveries, with the deliveries without a value last, and never more values than it
/// delivers.
///
/// The suite opens a batch subscription from `make_source(subject)` and publishes each of
/// `values` through `publish`. Across the batches that come back, every value is lent exactly
/// once, every delivery of a published value lends one, no batch is empty, and no batch lends
/// more values than it delivers.
///
/// The order is checked through a settlement, because the runtime settles delivery `i` by the
/// verdict on value `i`. The first of `values` and the first value unequal to it go out together
/// until a batch carries both; the first delivery of that batch is nacked with requeue and the
/// other acked, and the delivery that comes back must lend the value the batch lent first. Two
/// equal values would show no order, so `values` holds at least two distinct ones. A
/// subscription that hands out one value per batch in five rounds is within its contract, and a
/// transport that answers the requeue with [`AckError::Unsupported`] has nothing to bring back;
/// the order goes unchecked for either. The suite settles a batch of one before it reads the
/// next, so a subscription that hands out its next delivery only once the last one is settled
/// passes.
///
/// Where the runtime publishes the subscription's copies, a delivery of a batch is copied as on
/// [`carries`], from its payload and headers through the publisher `make_publisher` builds, and
/// the batch the copy comes in must lend the same value. On a [`BrokerMoves`] descriptor the suite
/// copies nothing and leaves `make_publisher` unused, as on [`carries`].
///
/// Last, a delivery whose value is gone (through `publish_without_value`) goes out in front of a
/// value, again until a batch carries both. No batch may lend a value for it, and the batch's
/// first delivery, requeued, must come back lending the value: a broker moves the deliveries
/// without a value past the end of the slice, where the runtime settles them by the
/// decode-failure policy. A delivery kept in its place would take the next delivery's value, and
/// the last delivery with one would be dropped.
///
/// # Examples
///
/// The same in-memory subscription as on [`carries`], whose batches keep the rows they read in
/// one vector beside the deliveries.
///
/// ```no_run
/// # mod demo {
/// # use std::convert::Infallible;
/// # use std::future::Future;
/// # use std::num::NonZeroUsize;
/// # use std::pin::Pin;
/// # use std::task::{Context, Poll, ready};
/// # use futures::{Stream, StreamExt};
/// # use ruststream::memory::{ConnectedMemoryBroker, MemoryError, MemoryMessage, MemorySubscriber};
/// # use ruststream::{AckError, BatchSlot, BatchStream, BatchSubscriber, CarriesBatch, HeaderMap, IncomingMessage, Settle, PublishMessageError};
/// # use ruststream::{NamedCopies, Subscribe, Subscriber, SubscriptionSource};
/// # #[derive(Debug, Clone, PartialEq)]
/// # pub struct Row(pub String);
/// # pub struct Rows(pub String);
/// # pub struct RowSubscriber(MemorySubscriber);
/// # pub struct Page { rows: Vec<Row>, deliveries: Vec<MemoryMessage> }
/// # impl SubscriptionSource<ConnectedMemoryBroker> for Rows {
/// #     type Subscriber = RowSubscriber;
/// #     type Copies = NamedCopies;
/// #     fn name(&self) -> &str { &self.0 }
/// #     async fn subscribe(self, c: &ConnectedMemoryBroker) -> Result<RowSubscriber, MemoryError> {
/// #         Ok(RowSubscriber(Subscribe::subscribe(c, &self.0).await?))
/// #     }
/// # }
/// # impl Subscriber for RowSubscriber {
/// #     type Message = MemoryMessage;
/// #     type Error = std::convert::Infallible;
/// #     const DELIVERS_BATCHES: bool = true;
/// #     fn stream(&mut self) -> impl Stream<Item = Result<MemoryMessage, Self::Error>> + Send + '_ {
/// #         self.0.stream()
/// #     }
/// # }
/// # impl BatchSubscriber for RowSubscriber {
/// #     type Batch = Page;
/// #     fn batches(&mut self, size: NonZeroUsize)
/// #         -> impl BatchStream<Page, Error = Self::Error> + Send + '_ {
/// #         Reading { inner: Box::pin(self.0.batches(size)), lent: Vec::new() }
/// #     }
/// # }
/// # pub struct Reading<Inner> { inner: Pin<Box<Inner>>, lent: Vec<MemoryMessage> }
/// # impl<Inner> Unpin for Reading<Inner> {}
/// # impl<Inner> BatchStream<Page> for Reading<Inner>
/// # where
/// #     Inner: BatchStream<Vec<MemoryMessage>, Error = Infallible>,
/// # {
/// #     type Error = Infallible;
/// #     fn poll_fill(mut self: Pin<&mut Self>, cx: &mut Context<'_>, slot: &mut Page)
/// #         -> Poll<Option<Result<(), Infallible>>> {
/// #         let this = &mut *self;
/// #         let step = ready!(this.inner.as_mut().poll_fill(cx, &mut this.lent));
/// #         let mut gone = Vec::new();
/// #         for msg in this.lent.drain(..) {
/// #             match std::str::from_utf8(msg.payload()).ok().filter(|t| *t != "gone") {
/// #                 Some(text) => { slot.rows.push(Row(text.to_owned())); slot.deliveries.push(msg) }
/// #                 None => gone.push(msg),
/// #             }
/// #         }
/// #         slot.deliveries.extend(gone);
/// #         Poll::Ready(step)
/// #     }
/// # }
/// # impl CarriesBatch<Row> for Page {
/// #     type Item = Row;
/// #     fn carried(&self) -> &[Row] { &self.rows }
/// # }
/// # impl BatchSlot for Page {
/// #     type Message = MemoryMessage;
/// #     fn with_capacity(size: NonZeroUsize) -> Self {
/// #         Page { rows: Vec::with_capacity(size.get()), deliveries: Vec::with_capacity(size.get()) }
/// #     }
/// #     fn hand_over(&mut self, taken: &mut Vec<MemoryMessage>) {
/// #         self.rows.clear();
/// #         self.deliveries.hand_over(taken);
/// #     }
/// # }
/// use ruststream::conformance::capabilities;
/// use ruststream::memory::MemoryBroker;
/// use ruststream::runtime::{PublishError, PublishExt};
/// use ruststream::{Outgoing, Serialized};
///
/// /// The bytes a row is published as.
/// #[derive(Outgoing, Serialized)]
/// struct Written(Vec<u8>);
///
/// pub async fn pages_conform() {
///     capabilities::carries_batch(
///         MemoryBroker::new,
///         |name| Rows(name.to_owned()),
///         ConnectedMemoryBroker::publisher,
///         async |connected: &ConnectedMemoryBroker, subject: &str, row: &Row| {
///             let written = Written(row.0.clone().into_bytes());
///             connected.publisher().message(&written).to(subject).publish().await
///         },
///         async |connected: &ConnectedMemoryBroker, subject: &str| {
///             let written = Written(b"gone".to_vec());
///             connected.publisher().message(&written).to(subject).publish().await
///         },
///         &[Row("ann".to_owned()), Row("bob".to_owned())],
///     )
///     .await;
/// }
/// # }
/// ```
///
/// # Panics
///
/// Panics with a descriptive message if any step violates the contract, or when `values` holds
/// fewer than two distinct values.
// A check is awaited on the test's own task and never spawned, so the caller's factories and
// values need not be `Send` or `Sync`.
#[allow(clippy::future_not_send)]
pub async fn carries_batch<
    B,
    Value,
    MkBroker,
    Src,
    MkSrc,
    Pub,
    MkPub,
    Publish,
    PublishError,
    Gone,
    GoneError,
>(
    make_broker: MkBroker,
    make_source: MkSrc,
    make_publisher: MkPub,
    publish: Publish,
    publish_without_value: Gone,
    values: &[Value],
) where
    B: SendBroker,
    MkBroker: Fn() -> B,
    Src: SubscriptionSource<Connected<B>> + Send,
    Src::Subscriber: BatchSubscriber + Send,
    <Src::Copies as CopyPath>::Path: CopyPathCheck,
    <Src::Subscriber as BatchSubscriber>::Batch: CarriesBatch<Value>,
    MkSrc: Fn(&str) -> Src,
    Pub: Publisher,
    MkPub: Fn(&Connected<B>) -> Pub,
    Publish: AsyncFn(&Connected<B>, &str, &Value) -> Result<(), PublishError>,
    PublishError: fmt::Debug,
    Gone: AsyncFn(&Connected<B>, &str) -> Result<(), GoneError>,
    GoneError: fmt::Debug,
    Value: PartialEq + Clone + fmt::Debug,
{
    const LABEL: &str = "carries_batch";
    let Some(pair) = distinct_pair(values) else {
        panic!(
            "{LABEL}: pass at least two distinct values, so a batch lending one twice or out of \
             order shows",
        );
    };

    let subject = unique_subject("conformance.carries_batch");
    let connected = within(make_broker().connect(), "carries_batch: connect")
        .await
        .expect("broker must connect");
    let mut subscriber = within(
        make_source(&subject).subscribe(&connected),
        "carries_batch: subscribe",
    )
    .await
    .expect("subscription must open after connect");

    for value in values {
        within(
            publish(&connected, &subject, value),
            "carries_batch: a publish",
        )
        .await
        .expect("publishing a value failed");
    }
    let batches = std::pin::pin!(subscriber.batches(BATCH));
    let mut stream = Handed::<_, <Src::Subscriber as BatchSubscriber>::Batch>::new(batches, BATCH);
    let mut unseen: Vec<&Value> = values.iter().collect();
    while !unseen.is_empty() {
        let (lent, deliveries) = next_page(
            &mut stream,
            DEFAULT_TIMEOUT,
            LABEL,
            "every published value must arrive",
        )
        .await;
        assert_eq!(
            lent.len(),
            deliveries.len(),
            "{LABEL}: every delivery of a published value must lend it",
        );
        for value in &lent {
            take_published(&mut unseen, value, LABEL);
        }
        for msg in deliveries {
            ack_or_unsupported(msg, LABEL).await;
        }
    }

    pages_keep_their_order(&connected, &publish, &mut stream, &subject, pair).await;
    let copy = a_batch_copy_lends_the_value(
        &connected,
        &make_publisher,
        &publish,
        &mut stream,
        &subject,
        &values[0],
    );
    if let Some(copy) = <<Src::Copies as CopyPath>::Path as CopyPathCheck>::copy_check(copy) {
        copy.await;
    }
    values_go_before_deliveries_without_one(
        &connected,
        &publish,
        &publish_without_value,
        &mut stream,
        &subject,
        &values[0],
    )
    .await;

    shutdown_within(connected, LABEL).await;
}

/// One value goes out, and its delivery is copied the way the runtime copies a delivery it
/// retries or dead-letters: its payload and headers, published to the same subject through the
/// publisher `make_publisher` builds, before the delivery itself is acknowledged. The copy must
/// lend the value the delivery lent.
// A check is awaited on the test's own task and never spawned, so the caller's factories and
// values need not be `Send` or `Sync`.
#[allow(clippy::future_not_send)]
async fn a_copy_lends_the_value<Conn, Value, Pub, MkPub, Publish, PublishError, S, M, E>(
    connected: &Conn,
    make_publisher: &MkPub,
    publish: &Publish,
    stream: &mut S,
    subject: &str,
    value: &Value,
) where
    Pub: Publisher,
    MkPub: Fn(&Conn) -> Pub,
    Publish: AsyncFn(&Conn, &str, &Value) -> Result<(), PublishError>,
    PublishError: fmt::Debug,
    S: Stream<Item = Result<M, E>> + Unpin,
    M: Settle + Carries<Value>,
    E: fmt::Debug,
    Value: PartialEq + fmt::Debug,
{
    const LABEL: &str = "carries: a copy of a delivery lends its value";

    let publisher = make_publisher(connected);
    within(publish(connected, subject, value), "carries: a publish")
        .await
        .expect("publishing a value failed");
    let msg = expect_within(
        stream,
        DEFAULT_TIMEOUT,
        LABEL,
        "the published value must arrive",
    )
    .await;
    publish_copy(&publisher, subject, &msg, LABEL).await;
    ack_or_unsupported(msg, LABEL).await;
    let copy = expect_within(stream, DEFAULT_TIMEOUT, LABEL, "the copy must arrive").await;
    assert_eq!(
        copy.carried(),
        Some(value),
        "{LABEL}: a copy of a delivery, published from its payload and headers the way the \
         runtime publishes a retry copy or a dead letter, must lend the value the delivery lent",
    );
    ack_or_unsupported(copy, LABEL).await;
}

/// The same for a batch: one value goes out, the delivery that brings it is copied from its
/// payload and headers before it is acknowledged, and the batch the copy comes in must lend the
/// value again.
// A check is awaited on the test's own task and never spawned, so the caller's factories and
// values need not be `Send` or `Sync`.
#[allow(clippy::future_not_send)]
async fn a_batch_copy_lends_the_value<
    Conn,
    Value,
    Pub,
    MkPub,
    Publish,
    PublishError,
    S,
    Batch,
    M,
    E,
>(
    connected: &Conn,
    make_publisher: &MkPub,
    publish: &Publish,
    stream: &mut S,
    subject: &str,
    value: &Value,
) where
    Pub: Publisher,
    MkPub: Fn(&Conn) -> Pub,
    Publish: AsyncFn(&Conn, &str, &Value) -> Result<(), PublishError>,
    PublishError: fmt::Debug,
    S: Stream<Item = Result<Batch, E>> + Unpin,
    Batch: CarriesBatch<Value> + BatchSlot<Message = M>,
    M: Settle,
    E: fmt::Debug,
    Value: PartialEq + Clone + fmt::Debug,
{
    const LABEL: &str = "carries_batch: a copy of a delivery lends its value";

    let publisher = make_publisher(connected);
    within(
        publish(connected, subject, value),
        "carries_batch: a publish",
    )
    .await
    .expect("publishing a value failed");
    let (_, deliveries) = next_page(
        &mut *stream,
        DEFAULT_TIMEOUT,
        LABEL,
        "the published value must arrive",
    )
    .await;
    for msg in deliveries {
        publish_copy(&publisher, subject, &msg, LABEL).await;
        ack_or_unsupported(msg, LABEL).await;
    }
    let (lent, deliveries) =
        next_page(&mut *stream, DEFAULT_TIMEOUT, LABEL, "the copy must arrive").await;
    assert_eq!(
        lent,
        slice::from_ref(value),
        "{LABEL}: a copy of a delivery, published from its payload and headers the way the \
         runtime publishes a retry copy or a dead letter, must lend the value the delivery lent",
    );
    for msg in deliveries {
        ack_or_unsupported(msg, LABEL).await;
    }
}

/// Publishes a copy of `msg` to `subject` the way the runtime does: its payload and its headers, or
/// the payload alone where the publisher keeps no headers there.
async fn publish_copy<Pub: Publisher, M: Settle>(
    publisher: &Pub,
    subject: &str,
    msg: &M,
    label: &str,
) {
    let mut copy = OutgoingMessage::new(subject, msg.payload());
    if publisher.carries_headers(subject) {
        copy = copy.with_headers(msg.headers().clone());
    }
    within(
        publisher.send(copy, None, FromFramework::__VALUE),
        &format!("{label}: publishing a copy"),
    )
    .await
    .expect("publishing a copy failed");
}

/// Two distinct values go out together until a batch carries both; the batch's first delivery is
/// requeued and the second acked, and what comes back must lend the value the batch lent first.
/// Equal values would lend the same value in either order, so a batch that reverses them would
/// pass. A batch of one shows no order and is acked before the next is read, so a subscription
/// that hands out its next delivery only once the last one is settled passes.
// A check is awaited on the test's own task and never spawned, so the caller's factories and
// values need not be `Send` or `Sync`.
#[allow(clippy::future_not_send)]
async fn pages_keep_their_order<Conn, Value, Publish, PublishError, S, Batch, M, E>(
    connected: &Conn,
    publish: &Publish,
    stream: &mut S,
    subject: &str,
    pair: [&Value; 2],
) where
    Publish: AsyncFn(&Conn, &str, &Value) -> Result<(), PublishError>,
    PublishError: fmt::Debug,
    S: Stream<Item = Result<Batch, E>> + Unpin,
    Batch: CarriesBatch<Value> + BatchSlot<Message = M>,
    M: Settle,
    E: fmt::Debug,
    Value: PartialEq + Clone + fmt::Debug,
{
    const LABEL: &str = "carries_batch: a batch lends its values in delivery order";

    for _ in 0..ROUNDS {
        for value in pair {
            within(
                publish(connected, subject, value),
                "carries_batch: a publish",
            )
            .await
            .expect("publishing a value failed");
        }
        let mut shared = None;
        let mut delivered = 0;
        while delivered < 2 {
            let (lent, deliveries) = next_page(
                &mut *stream,
                DEFAULT_TIMEOUT,
                LABEL,
                "both published values must arrive",
            )
            .await;
            delivered += deliveries.len();
            if lent.len() > 1 {
                shared = Some((lent, deliveries));
            } else {
                for msg in deliveries {
                    ack_or_unsupported(msg, LABEL).await;
                }
            }
        }
        let Some((lent, deliveries)) = shared else {
            continue;
        };
        let first = lent[0].clone();
        let mut requeued = false;
        for (element, msg) in deliveries.into_iter().enumerate() {
            if element == 0 {
                requeued = nack_requeue(msg, LABEL).await;
            } else {
                ack_or_unsupported(msg, LABEL).await;
            }
        }
        if !requeued {
            return;
        }
        let (lent, deliveries) = next_page(
            &mut *stream,
            REDELIVERY_TIMEOUT,
            LABEL,
            "the delivery nacked with requeue must come back",
        )
        .await;
        assert_eq!(
            lent,
            [first],
            "{LABEL}: the value at index `i` must belong to the `i`-th delivery: the first \
             delivery was nacked with requeue, and what came back must lend the value the batch \
             lent first",
        );
        for msg in deliveries {
            ack_or_unsupported(msg, LABEL).await;
        }
        return;
    }
}

/// A delivery without a value goes out in front of one with a value until a batch carries both.
/// The batch lends the one value; its first delivery is requeued and the other dropped the way the
/// decode policy drops it, and what comes back must lend that value: the delivery without one sat
/// past the end of the slice. A subscription that never puts the two in one batch, or a transport
/// that answers the requeue with [`AckError::Unsupported`], leaves the position unchecked; every
/// batch is still held to lending nothing for the delivery without a value. A batch of one is
/// settled before the next is read, as in [`pages_keep_their_order`].
// A check is awaited on the test's own task and never spawned, so the caller's factories and
// values need not be `Send` or `Sync`.
#[allow(clippy::future_not_send)]
async fn values_go_before_deliveries_without_one<
    Conn,
    Value,
    Publish,
    PublishError,
    Gone,
    GoneError,
    S,
    Batch,
    M,
    E,
>(
    connected: &Conn,
    publish: &Publish,
    publish_without_value: &Gone,
    stream: &mut S,
    subject: &str,
    value: &Value,
) where
    Publish: AsyncFn(&Conn, &str, &Value) -> Result<(), PublishError>,
    PublishError: fmt::Debug,
    Gone: AsyncFn(&Conn, &str) -> Result<(), GoneError>,
    GoneError: fmt::Debug,
    S: Stream<Item = Result<Batch, E>> + Unpin,
    Batch: CarriesBatch<Value> + BatchSlot<Message = M>,
    M: Settle,
    E: fmt::Debug,
    Value: PartialEq + Clone + fmt::Debug,
{
    const LABEL: &str = "carries_batch: a delivery without a value goes last";

    for _ in 0..ROUNDS {
        within(
            publish_without_value(connected, subject),
            "carries_batch: publishing a delivery without a value",
        )
        .await
        .expect("making a delivery without a value failed");
        within(
            publish(connected, subject, value),
            "carries_batch: a publish",
        )
        .await
        .expect("publishing a value failed");
        let mut lent_by_all = Vec::new();
        let mut shared = None;
        let mut delivered = 0;
        while delivered < 2 {
            let (lent, deliveries) = next_page(
                &mut *stream,
                DEFAULT_TIMEOUT,
                LABEL,
                "both deliveries must arrive",
            )
            .await;
            delivered += deliveries.len();
            lent_by_all.extend(lent.iter().cloned());
            if deliveries.len() > 1 {
                shared = Some((lent, deliveries));
            } else {
                for (element, msg) in deliveries.into_iter().enumerate() {
                    if element >= lent.len() {
                        drop_unread(msg, LABEL).await;
                    } else {
                        ack_or_unsupported(msg, LABEL).await;
                    }
                }
            }
        }
        assert!(
            lent_by_all == slice::from_ref(value),
            "{LABEL}: a delivery without a value must be lent none: it goes past the end of the \
             slice, where the runtime settles it by the decode-failure policy; the batches lent \
             {lent_by_all:?} for one value and one delivery without a value",
        );
        let Some((lent, deliveries)) = shared else {
            continue;
        };
        let mut requeued = false;
        for (element, msg) in deliveries.into_iter().enumerate() {
            if element >= lent.len() {
                drop_unread(msg, LABEL).await;
            } else if element == 0 {
                requeued = nack_requeue(msg, LABEL).await;
            } else {
                ack_or_unsupported(msg, LABEL).await;
            }
        }
        if !requeued {
            return;
        }
        let (lent, deliveries) = next_page(
            &mut *stream,
            REDELIVERY_TIMEOUT,
            LABEL,
            "the delivery nacked with requeue must come back",
        )
        .await;
        assert_eq!(
            lent,
            slice::from_ref(value),
            "{LABEL}: a delivery without a value must come after every delivery with one: the \
             batch's first delivery was nacked with requeue, and what came back must lend the \
             value the batch lent",
        );
        for msg in deliveries {
            ack_or_unsupported(msg, LABEL).await;
        }
        return;
    }
}

/// The next batch off `stream`: the values it lent, cloned, and its deliveries. An empty batch
/// fails here, because a stream that keeps yielding them never delivers what was published and
/// no read of it ever times out; so does a batch that lends more values than it delivers, because
/// the runtime settles delivery `i` by the verdict on value `i`.
async fn next_page<S, Batch, M, E, Value>(
    stream: &mut S,
    within: Duration,
    label: &str,
    expected: &str,
) -> (Vec<Value>, Vec<M>)
where
    S: Stream<Item = Result<Batch, E>> + Unpin,
    Batch: CarriesBatch<Value> + BatchSlot<Message = M>,
    E: fmt::Debug,
    Value: Clone + fmt::Debug,
{
    let batch = timeout(within, stream.next())
        .await
        .unwrap_or_else(|_| panic!("{label}: nothing arrived within {within:?}; {expected}"))
        .unwrap_or_else(|| panic!("{label}: the batch stream ended; {expected}"))
        .unwrap_or_else(|err| panic!("{label}: the batch stream yielded an error: {err:?}"));
    let mut batch = batch;
    let lent = batch.carried().to_vec();
    let mut deliveries = Vec::new();
    batch.hand_over(&mut deliveries);
    assert!(
        !deliveries.is_empty(),
        "{label}: a yielded batch must not be empty; {expected}",
    );
    assert!(
        lent.len() <= deliveries.len(),
        "{label}: a batch must never lend more values than it delivers: it lent {lent:?} for {} \
         deliveries",
        deliveries.len(),
    );
    (lent, deliveries)
}

/// The first of `values` and the first one unequal to it, or `None` when `values` holds no two
/// distinct values.
fn distinct_pair<Value: PartialEq>(values: &[Value]) -> Option<[&Value; 2]> {
    let (first, rest) = values.split_first()?;
    let other = rest.iter().find(|value| *value != first)?;
    Some([first, other])
}

/// Strikes `lent` off the values still unseen, failing when it was never published or already
/// lent once.
fn take_published<Value: PartialEq + fmt::Debug>(
    unseen: &mut Vec<&Value>,
    lent: &Value,
    label: &str,
) {
    let position = unseen
        .iter()
        .position(|value| *value == lent)
        .unwrap_or_else(|| {
            panic!(
                "{label}: a delivery lent a value that was not published, or lent one value twice: \
             {lent:?}",
            )
        });
    unseen.remove(position);
}

/// Drops a delivery its handler never saw, the way the runtime's default decode policy settles
/// it, accepting a transport that has no settlement.
async fn drop_unread<M: Settle>(msg: M, label: &str) {
    match within(msg.nack(false), &format!("{label}: a nack")).await {
        Ok(()) | Err(AckError::Unsupported) => {}
        Err(other) => panic!("{label}: nack must succeed or be unsupported, got: {other:?}"),
    }
}
