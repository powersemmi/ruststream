//! A subscription whose deliveries carry a typed value, over the local memory bus.
//!
//! This is what a device broker whose client reads a record itself looks like to the embedded
//! runner: the handler wants the record, not the bytes it came from. The bus carries bytes only,
//! so the subscription here reads each payload as a [`Row`] the way such a client would, and a
//! payload with no byte stands for a row that is gone: the delivery carries no value.
//!
//! A batch keeps its rows in one buffer and its deliveries in another, and lends the rows as one
//! slice. The buffers are [`BatchVec`], so the same code runs with the framework's `alloc` and
//! without it. A delivery whose row is gone goes past the end of the slice.
//!
//! The file is included by the test that names it, which imports the `Stream` trait of its own
//! dependencies: `use super::Stream;` reads that import.
#![allow(dead_code)]

use core::iter::once;
use core::mem;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, ready};
use core::time::Duration;

use ruststream::codec::CodecError;
use ruststream::memory::local::LocalMemorySource;
use ruststream::runtime::{Input, IntoSource, SoloCarried};
use ruststream::{
    AckError, AddressedCopies, BatchSlot, BatchStream, BatchSubscriber, Carries, CarriesBatch,
    ConnectedBroker, Headers, IncomingMessage, RedeliveryAddress, RedeliveryAddressed, Settle,
    Subscriber, SubscriptionSource,
};

use ruststream_core::{BatchVec, MaybeSend};

use super::Stream;

/// The value a delivery carries: the service's own struct, read from the first payload byte.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row {
    pub(crate) id: u8,
}

impl Row {
    /// Reads a payload the way the client reads a row; an empty one is a row that is gone.
    fn read(payload: &[u8]) -> Option<Self> {
        payload.first().map(|id| Self { id: *id })
    }
}

// What a broker crate's derive writes for its row type: the type rides the carried lane.
impl Input for Row {
    type Axis = SoloCarried<Self>;
}

/// The subscription descriptor: one name of the local bus, read as rows.
#[derive(Clone)]
pub(crate) struct Rows {
    source: LocalMemorySource,
}

impl Rows {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            source: LocalMemorySource::new(name),
        }
    }
}

// What lets a body mount on the descriptor by value, `subscriber(Rows::new(..), body)`.
impl IntoSource for Rows {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<Conn> SubscriptionSource<Conn> for Rows
where
    Conn: ConnectedBroker,
    LocalMemorySource: SubscriptionSource<Conn, Copies = AddressedCopies>,
    <LocalMemorySource as SubscriptionSource<Conn>>::Subscriber: BatchSubscriber,
{
    type Subscriber = RowSubscriber<<LocalMemorySource as SubscriptionSource<Conn>>::Subscriber>;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        SubscriptionSource::<Conn>::name(&self.source)
    }

    fn static_name(&self) -> Option<&'static str> {
        SubscriptionSource::<Conn>::static_name(&self.source)
    }

    async fn subscribe(self, connected: &Conn) -> Result<Self::Subscriber, Conn::Error> {
        let inner = SubscriptionSource::<Conn>::subscribe(self.source, connected).await?;
        Ok(RowSubscriber { inner })
    }
}

impl<Conn> RedeliveryAddressed<Conn> for Rows
where
    Conn: ConnectedBroker,
    LocalMemorySource:
        SubscriptionSource<Conn, Copies = AddressedCopies> + RedeliveryAddressed<Conn>,
    <LocalMemorySource as SubscriptionSource<Conn>>::Subscriber: BatchSubscriber,
{
    fn redelivery_address(
        &self,
        connected: &Conn,
    ) -> impl Future<Output = Result<RedeliveryAddress, Conn::Error>> {
        RedeliveryAddressed::<Conn>::redelivery_address(&self.source, connected)
    }
}

/// The subscription itself: the bus's own, with each delivery read as a row.
pub(crate) struct RowSubscriber<Inner> {
    inner: Inner,
}

impl<Inner: Subscriber> Subscriber for RowSubscriber<Inner> {
    type Message = RowDelivery<Inner::Message>;
    type Error = Inner::Error;

    const READS_HEADERS: bool = Inner::READS_HEADERS;
    const DELIVERS_BATCHES: bool = Inner::DELIVERS_BATCHES;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + '_ {
        Deliveries {
            inner: &mut self.inner,
        }
    }
}

/// The bus's stream, each delivery read as a row.
struct Deliveries<'a, Inner> {
    inner: &'a mut Inner,
}

impl<Inner: Subscriber> Stream for Deliveries<'_, Inner> {
    type Item = Result<RowDelivery<Inner::Message>, Inner::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // The local bus's stream reads the subscription in place and keeps nothing between polls,
        // so it is opened again for each poll, which spares pinning it inside this struct.
        let this = self.get_mut();
        let mut stream = pin!(this.inner.stream());
        let next = ready!(stream.as_mut().poll_next(cx));
        Poll::Ready(next.map(|delivery| delivery.map(RowDelivery::read)))
    }
}

// A page of rows: the bus's own batch, each delivery read, the rows kept apart from the
// deliveries that settle them.
impl<Inner> BatchSubscriber for RowSubscriber<Inner>
where
    Inner: BatchSubscriber,
    Inner::Batch: Unpin,
{
    type Batch = RowBatch<Inner::Message>;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = <Self as Subscriber>::Error> + '_ {
        Pages {
            inner: &mut self.inner,
            size,
            lent: <Inner::Batch as BatchSlot>::with_capacity(size),
        }
    }
}

/// The bus's pages, read as rows into the slot the runtime lends.
struct Pages<'a, Inner: BatchSubscriber> {
    inner: &'a mut Inner,
    size: NonZeroUsize,
    /// The bus's own slot, emptied into the page.
    lent: Inner::Batch,
}

impl<Inner> BatchStream<RowBatch<Inner::Message>> for Pages<'_, Inner>
where
    Inner: BatchSubscriber,
    Inner::Batch: Unpin,
{
    type Error = Inner::Error;

    fn poll_fill(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slot: &mut RowBatch<Inner::Message>,
    ) -> Poll<Option<Result<(), Self::Error>>> {
        // The local bus's batch stream keeps nothing between polls, so it is opened again for
        // each poll, which spares pinning it inside this struct.
        let this = self.get_mut();
        let step = {
            let mut stream = pin!(this.inner.batches(this.size));
            ready!(stream.as_mut().poll_fill(cx, &mut this.lent))
        };
        if matches!(step, Some(Ok(()))) {
            let mut page = BatchVec::new();
            this.lent.hand_over(&mut page);
            slot.fill(page);
        }
        Poll::Ready(step)
    }
}

/// One delivery and the row read out of it; `None` where the row is gone, and on a delivery a
/// batch holds, whose row the batch lends.
pub(crate) struct RowDelivery<Inner> {
    inner: Inner,
    row: Option<Row>,
}

impl<Inner: IncomingMessage> RowDelivery<Inner> {
    /// Reads one delivery as a row.
    fn read(inner: Inner) -> Self {
        let row = Row::read(inner.payload());
        Self { inner, row }
    }
}

impl<Inner> Carries<Row> for RowDelivery<Inner> {
    fn carried(&self) -> Option<&Row> {
        self.row.as_ref()
    }
}

impl<Inner: IncomingMessage> IncomingMessage for RowDelivery<Inner> {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &Headers {
        self.inner.headers()
    }

    fn decode_error(&self) -> Option<&CodecError> {
        self.inner.decode_error()
    }

    fn redelivery_count(&self) -> Option<u64> {
        self.inner.redelivery_count()
    }
}

impl<Inner: Settle> Settle for RowDelivery<Inner> {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.inner.ack()
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.inner.nack(requeue)
    }

    fn supports_nack_after(&self) -> bool {
        self.inner.supports_nack_after()
    }

    fn nack_after(self, delay: Duration) -> impl Future<Output = Result<(), AckError>> {
        self.inner.nack_after(delay)
    }
}

/// One page: the rows in one buffer, the deliveries that settle them in another, in the same
/// order, and the deliveries whose row is gone after them.
pub(crate) struct RowBatch<Inner> {
    rows: BatchVec<Row>,
    deliveries: BatchVec<RowDelivery<Inner>>,
}

impl<Inner: IncomingMessage> RowBatch<Inner> {
    /// Reads a page into the slot, the rows apart from the deliveries.
    fn fill(&mut self, page: BatchVec<Inner>) {
        let mut gone = BatchVec::new();
        for inner in page {
            match Row::read(inner.payload()) {
                Some(row) => {
                    self.rows.extend(once(row));
                    self.deliveries
                        .extend(once(RowDelivery { inner, row: None }));
                }
                None => gone.extend(once(RowDelivery { inner, row: None })),
            }
        }
        self.deliveries.extend(gone);
    }
}

impl<Inner> CarriesBatch<Row> for RowBatch<Inner> {
    type Item = Row;

    fn carried(&self) -> &[Row] {
        &self.rows
    }
}

impl<Inner: IncomingMessage + MaybeSend> BatchSlot for RowBatch<Inner> {
    type Message = RowDelivery<Inner>;

    fn with_capacity(_size: NonZeroUsize) -> Self {
        Self {
            rows: BatchVec::new(),
            deliveries: BatchVec::new(),
        }
    }

    // The rows go with the deliveries: a page that handed its batch over holds nothing for the
    // next one.
    fn hand_over(&mut self, taken: &mut BatchVec<RowDelivery<Inner>>) {
        self.rows.clear();
        taken.extend(mem::take(&mut self.deliveries));
    }
}
