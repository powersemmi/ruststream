//! A subscription whose deliveries carry a typed value, over the in-memory broker.
//!
//! This is what a broker whose client decodes a delivery itself looks like to the runtime: a
//! database queue reads a row through its driver, and a handler wants that row, not the bytes it
//! came from. The in-memory broker carries bytes only, so the subscription here reads each
//! payload as a row the way such a client would, and a payload that is no row stands for a
//! claimed id whose row is gone: the delivery carries no value.
//!
//! A batch holds its rows in one vector and its deliveries in another, the way a client that
//! fetches a page of rows does, and lends the rows as one slice. Deliveries whose row is gone go
//! last, past the end of that slice.
//!
//! A payload that holds the word [`UNREADABLE`] stands for a row whose columns do not decode: its
//! delivery reports [`UNREADABLE_REASON`] as its decode error. On its own such a delivery still
//! lends the row it read, which the runtime must not ask for. A page lends no row for it and puts
//! it past the end of the slice, because the body reads the slice before the runtime reaches the
//! deliveries.
//!
//! A row is written `id:name` (`7:alice`). A [`Fault`] breaks the subscription in one way, for the
//! conformance checks that must fail against it. The descriptor declares [`AddressedCopies`];
//! [`Rows::copy_path`] declares another copy path, for the checks that hold only where the runtime
//! publishes copies. Each suite that names this module uses part of it, hence the `dead_code`
//! allowance.
#![allow(dead_code)]

use std::convert::Infallible;
use std::future::ready;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::str;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll, ready};
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::codec::CodecError;
use ruststream::memory::{
    ConnectedMemoryBroker, Discarding, LogMode, MemoryError, MemoryMessage, MemorySeeker,
    MemorySubscriber, Retaining,
};
use ruststream::runtime::{Input, IntoSource, SoloCarried};
use ruststream::{
    AckError, AddressedCopies, BatchSlot, BatchStream, BatchSubscriber, BuildBatchContext, Carries,
    CarriesBatch, CopyPath, Field, HeaderMap, IncomingMessage, RedeliveryAddress,
    RedeliveryAddressed, Seekable, Settle, Subscribe, Subscriber, SubscriptionSource,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The value a delivery carries: the service's own struct, with no serde model.
#[derive(Debug, Clone, PartialEq, Eq, schemars::JsonSchema)]
pub(crate) struct Row {
    pub(crate) id: u64,
    pub(crate) name: String,
}

impl Row {
    pub(crate) fn new(id: u64, name: &str) -> Self {
        Self {
            id,
            name: name.to_owned(),
        }
    }

    /// The payload a test publishes for this row.
    pub(crate) fn payload(&self) -> String {
        format!("{}:{}", self.id, self.name)
    }

    /// Reads a payload the way the client reads a row; anything else is a row that is gone.
    fn read(payload: &[u8]) -> Option<Self> {
        let text = str::from_utf8(payload).ok()?;
        let (id, name) = text.split_once(':')?;
        Some(Self::new(id.parse().ok()?, name))
    }
}

// What a broker crate's derive writes for its row type: the type rides the carried lane.
impl Input for Row {
    type Axis = SoloCarried<Self>;
}

/// The word that marks a payload whose row does not decode.
pub(crate) const UNREADABLE: &str = "unreadable";

/// What a delivery with a marked payload reports as its decode error.
pub(crate) const UNREADABLE_REASON: &str =
    "the column `amount` holds text, the field is an integer";

/// The decode error a delivery with `payload` reports: the client met it reading the row.
pub(crate) fn reported(payload: &[u8]) -> Option<CodecError> {
    payload
        .windows(UNREADABLE.len())
        .any(|word| word == UNREADABLE.as_bytes())
        .then(|| CodecError::Decode(UNREADABLE_REASON.into()))
}

/// One way a broker can break the carried lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Fault {
    /// Behaves.
    #[default]
    None,
    /// Every delivery lends the first row the subscription read: a value cached past its
    /// delivery.
    StaleValue,
    /// A delivery whose row is gone lends a placeholder row instead of nothing; a page lends one
    /// for it, at its place past the rows it read.
    PlaceholderForGone,
    /// A page lends its rows in the reverse order of its deliveries.
    ReversedPage,
    /// A page lends one row more than it delivers.
    ExtraRow,
    /// A page keeps a delivery whose row is gone in front of the deliveries with one, in the
    /// order they arrived, instead of moving it past the end of the slice.
    GoneFirst,
    /// A delivery answers its payload with no bytes, so a copy published of it carries nothing to
    /// read the row from. A fault where the runtime publishes copies (a retry copy, a dead
    /// letter); within the contract where the broker moves a delivery itself.
    EmptyPayload,
    /// Within the contract: every page holds one delivery, so no page shows an order.
    OnePerPage,
    /// Within the contract: the transport cannot requeue, so a nack with requeue drops the
    /// delivery and answers that it is unsupported.
    NoRequeue,
    /// Every page comes back empty, each a moment after it is asked for: a client that answers
    /// every poll with nothing, so no read of the batch stream ever times out.
    EmptyPages,
    /// Within the contract: a page holds one delivery, and the next page comes only once that
    /// delivery is settled, as from a subscription with a prefetch of one.
    OneInFlight,
}

/// The subscription descriptor: one subject of the in-memory bus, read as rows, whose copies take
/// the copy path `Copies`.
#[derive(Debug, Clone)]
pub(crate) struct Rows<Copies = AddressedCopies> {
    name: String,
    fault: Fault,
    copies: PhantomData<fn() -> Copies>,
}

impl Rows {
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            fault: Fault::None,
            copies: PhantomData,
        }
    }
}

impl<Copies> Rows<Copies> {
    /// The same subscription, broken in one way.
    pub(crate) fn faulty(self, fault: Fault) -> Self {
        Self { fault, ..self }
    }

    /// The same subscription, declaring the copy path `Path`.
    pub(crate) fn copy_path<Path: CopyPath>(self) -> Rows<Path> {
        Rows {
            name: self.name,
            fault: self.fault,
            copies: PhantomData,
        }
    }
}

// What lets a body mount on the descriptor by value, `subscriber(Rows::new(..), body)`.
impl<Copies> IntoSource for Rows<Copies> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<Log: LogMode, Copies: CopyPath> SubscriptionSource<ConnectedMemoryBroker<Log>>
    for Rows<Copies>
{
    type Subscriber = RowSubscriber<Log>;
    type Copies = Copies;

    fn name(&self) -> &str {
        &self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker<Log>,
    ) -> Result<RowSubscriber<Log>, MemoryError> {
        Ok(RowSubscriber {
            inner: Subscribe::subscribe(connected, &self.name).await?,
            fault: self.fault,
            first: None,
        })
    }
}

impl<Log: LogMode> RedeliveryAddressed<ConnectedMemoryBroker<Log>> for Rows {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker<Log>,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name.clone())))
    }
}

/// The subscription itself: the bus's own, with each delivery read as a row.
pub(crate) struct RowSubscriber<Log = Discarding> {
    inner: MemorySubscriber<Log>,
    fault: Fault,
    /// The first row read, which a stale subscription keeps lending.
    first: Option<Row>,
}

impl<Log: LogMode> RowSubscriber<Log> {
    /// Reads one delivery as a row, the way the subscription's fault has it.
    fn read(fault: Fault, first: &mut Option<Row>, inner: MemoryMessage<Log>) -> RowDelivery<Log> {
        let row = match (fault, Row::read(inner.payload())) {
            (Fault::StaleValue, Some(row)) => Some(first.get_or_insert(row).clone()),
            (Fault::PlaceholderForGone, None) => Some(Row::new(0, "placeholder")),
            (_, row) => row,
        };
        let error = reported(inner.payload());
        RowDelivery {
            inner,
            row,
            fault,
            slot: None,
            error,
        }
    }
}

impl<Log: LogMode> Subscriber for RowSubscriber<Log> {
    type Message = RowDelivery<Log>;
    type Error = Infallible;

    const DELIVERS_BATCHES: bool = true;

    fn stream(&mut self) -> impl Stream<Item = Result<RowDelivery<Log>, Self::Error>> + Send + '_ {
        let fault = self.fault;
        let first = &mut self.first;
        self.inner
            .stream()
            .map(move |delivery| delivery.map(|inner| Self::read(fault, first, inner)))
    }
}

/// A page of rows: the bus's own batch, each delivery read, the rows kept apart from the
/// deliveries that settle them.
impl<Log: LogMode> BatchSubscriber for RowSubscriber<Log> {
    type Batch = RowBatch<Log>;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<RowBatch<Log>, Error = Self::Error> + Send + '_ {
        let fault = self.fault;
        let size = if matches!(fault, Fault::OnePerPage | Fault::OneInFlight) {
            NonZeroUsize::MIN
        } else {
            size
        };
        Pages {
            inner: Box::pin(self.inner.batches(size)),
            lent: Vec::new(),
            fault,
            in_flight: Arc::new(Semaphore::new(1)),
            acquiring: None,
            held: None,
            yielded: false,
        }
    }
}

type Acquiring = Pin<Box<dyn Future<Output = Option<OwnedSemaphorePermit>> + Send>>;

/// The bus's pages, read as rows into the slot the runtime lends.
struct Pages<Inner, Log> {
    inner: Pin<Box<Inner>>,
    /// The bus's own slot, emptied into the page.
    lent: Vec<MemoryMessage<Log>>,
    fault: Fault,
    in_flight: Arc<Semaphore>,
    /// The wait for the subscription's one place, where a page holds it until it is settled.
    acquiring: Option<Acquiring>,
    held: Option<OwnedSemaphorePermit>,
    /// Whether the page that is empty by fault already yielded to the scheduler.
    yielded: bool,
}

impl<Inner, Log> Unpin for Pages<Inner, Log> {}

impl<Inner, Log: LogMode> Pages<Inner, Log>
where
    Inner: BatchStream<Vec<MemoryMessage<Log>>, Error = Infallible>,
{
    fn poll_page(
        &mut self,
        cx: &mut TaskContext<'_>,
        slot: &mut RowBatch<Log>,
    ) -> Poll<Option<Result<(), Infallible>>> {
        if self.fault == Fault::EmptyPages {
            // A page with nothing in it, each after one turn of the scheduler.
            if !self.yielded {
                self.yielded = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.yielded = false;
            return Poll::Ready(Some(Ok(())));
        }
        if self.fault == Fault::OneInFlight && self.held.is_none() {
            let in_flight = Arc::clone(&self.in_flight);
            let acquiring = self.acquiring.get_or_insert_with(|| {
                Box::pin(async move { in_flight.acquire_owned().await.ok() })
            });
            let Some(permit) = ready!(acquiring.as_mut().poll(cx)) else {
                return Poll::Ready(None);
            };
            self.acquiring = None;
            self.held = Some(permit);
        }
        let step = ready!(self.inner.as_mut().poll_fill(cx, &mut self.lent));
        if matches!(step, Some(Ok(()))) {
            slot.fill(self.lent.drain(..), self.fault);
            if let Some(permit) = self.held.take() {
                slot.holding(permit);
            }
        }
        Poll::Ready(step)
    }
}

impl<Inner, Log: LogMode> BatchStream<RowBatch<Log>> for Pages<Inner, Log>
where
    Inner: BatchStream<Vec<MemoryMessage<Log>>, Error = Infallible>,
{
    type Error = Infallible;

    fn poll_fill(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        slot: &mut RowBatch<Log>,
    ) -> Poll<Option<Result<(), Infallible>>> {
        self.get_mut().poll_page(cx, slot)
    }
}

// The bus replays its log on a seek, so a test can hand a subscription a whole page at once.
impl Seekable for RowSubscriber<Retaining> {
    type Seeker = MemorySeeker;

    fn seeker(&self) -> MemorySeeker {
        self.inner.seeker()
    }
}

/// One delivery and the row read out of it; `None` where the row is gone, and on a delivery a
/// batch handed its row to the batch's own vector.
pub(crate) struct RowDelivery<Log = Discarding> {
    inner: MemoryMessage<Log>,
    row: Option<Row>,
    fault: Fault,
    /// The subscription's one slot for a delivery in flight, where it has one: given back once
    /// the delivery is settled.
    slot: Option<OwnedSemaphorePermit>,
    /// The error the client met reading the row, where the payload is marked unreadable.
    error: Option<CodecError>,
}

impl<Log> Carries<Row> for RowDelivery<Log> {
    fn carried(&self) -> Option<&Row> {
        self.row.as_ref()
    }
}

impl<Log: LogMode> IncomingMessage for RowDelivery<Log> {
    fn payload(&self) -> &[u8] {
        if self.fault == Fault::EmptyPayload {
            return &[];
        }
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }

    fn decode_error(&self) -> Option<&CodecError> {
        self.error.as_ref()
    }

    fn redelivery_count(&self) -> Option<u64> {
        self.inner.redelivery_count()
    }
}

impl<Log: LogMode> Settle for RowDelivery<Log> {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> + Send {
        let settled = self.inner.ack();
        let slot = self.slot;
        async move {
            let settled = settled.await;
            drop(slot);
            settled
        }
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> + Send {
        let unsupported = requeue && self.fault == Fault::NoRequeue;
        let settled = self.inner.nack(requeue && !unsupported);
        let slot = self.slot;
        async move {
            let settled = settled.await;
            drop(slot);
            settled?;
            if unsupported {
                return Err(AckError::Unsupported);
            }
            Ok(())
        }
    }

    fn supports_nack_after(&self) -> bool {
        self.inner.supports_nack_after()
    }

    fn nack_after(self, delay: Duration) -> impl Future<Output = Result<(), AckError>> + Send {
        let settled = self.inner.nack_after(delay);
        let slot = self.slot;
        async move {
            let settled = settled.await;
            drop(slot);
            settled
        }
    }
}

/// One page: the rows in one vector, the deliveries that settle them in another, in the same
/// order, and the deliveries whose row is gone after them.
pub(crate) struct RowBatch<Log = Discarding> {
    rows: Vec<Row>,
    deliveries: Vec<RowDelivery<Log>>,
}

impl<Log: LogMode> RowBatch<Log> {
    /// Reads a page into the slot, the rows apart from the deliveries.
    fn fill(&mut self, page: impl Iterator<Item = MemoryMessage<Log>>, fault: Fault) {
        let mut gone = Vec::new();
        for inner in page {
            let error = reported(inner.payload());
            // The body reads the slice before the runtime reaches the deliveries, so a delivery
            // that reports a decode error lends no row: it goes past the end of the slice.
            let row = if error.is_some() {
                None
            } else {
                Row::read(inner.payload())
            };
            match row {
                Some(row) => {
                    self.rows.push(row);
                    self.deliveries.push(RowDelivery {
                        inner,
                        row: None,
                        fault,
                        slot: None,
                        error,
                    });
                }
                None if fault == Fault::GoneFirst => {
                    self.deliveries.push(RowDelivery {
                        inner,
                        row: None,
                        fault,
                        slot: None,
                        error,
                    });
                }
                None => gone.push(RowDelivery {
                    inner,
                    row: None,
                    fault,
                    slot: None,
                    error,
                }),
            }
        }
        self.place(gone, fault);
    }

    /// Puts the deliveries whose row is gone after the rest, and the page's own fault on its rows.
    fn place(&mut self, gone: Vec<RowDelivery<Log>>, fault: Fault) {
        if fault == Fault::PlaceholderForGone {
            self.rows
                .extend(gone.iter().map(|_| Row::new(0, "placeholder")));
        }
        self.deliveries.extend(gone);
        match fault {
            Fault::ReversedPage => self.rows.reverse(),
            Fault::ExtraRow => self.rows.push(Row::new(0, "extra")),
            _ => {}
        }
    }

    /// The same page, its one delivery holding the subscription's slot until it is settled.
    fn holding(&mut self, slot: OwnedSemaphorePermit) {
        if let Some(delivery) = self.deliveries.first_mut() {
            delivery.slot = Some(slot);
        }
    }
}

impl<Log> CarriesBatch<Row> for RowBatch<Log> {
    type Item = Row;

    fn carried(&self) -> &[Row] {
        &self.rows
    }
}

impl<Log: LogMode> BatchSlot for RowBatch<Log> {
    type Message = RowDelivery<Log>;

    fn with_capacity(size: NonZeroUsize) -> Self {
        Self {
            rows: Vec::with_capacity(size.get()),
            deliveries: Vec::with_capacity(size.get()),
        }
    }

    // The rows go with the deliveries: a page that handed its batch over holds nothing for the
    // next one.
    fn hand_over(&mut self, taken: &mut Vec<RowDelivery<Log>>) {
        self.rows.clear();
        self.deliveries.hand_over(taken);
    }
}

/// What a page's handler reads of the page itself: how many rows it fetched. On the carried lane
/// the batch context is built from the batch, because the batch stays whole while the body reads
/// its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageContext {
    pub(crate) rows: usize,
}

impl<Log> BuildBatchContext<RowBatch<Log>> for PageContext {
    fn build(page: &RowBatch<Log>) -> Self {
        Self {
            rows: page.rows.len(),
        }
    }
}

// The copies a retry publishes build their context from one delivery, which knows no page.
impl<Log> BuildBatchContext<RowDelivery<Log>> for PageContext {
    fn build(_one: &RowDelivery<Log>) -> Self {
        Self { rows: 1 }
    }
}

/// The key a handler reads the page's row count with.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PageRows;

impl Field<PageContext> for PageRows {
    type Value<'a> = usize;

    fn get(self, src: &PageContext) -> usize {
        src.rows
    }
}
