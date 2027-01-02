//! Doubles over the local bus for publishers and subscriptions whose envelope has no headers, and
//! for a subscription the broker counts in one of its modes.

// Each binary and snapshot includes the whole file and names only its part of it.
#![allow(dead_code)]
// The bus is not `Send`, and neither is anything that holds it.
#![allow(clippy::future_not_send)]

use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;
use std::error::Error;
use std::io;

use embassy_time::{Duration as Ticks, Timer};
use futures::{Stream, StreamExt};
use ruststream::memory::local::{
    ClosedLocalMemoryBroker, ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryError,
    LocalMemoryMessage, LocalMemoryPublish, LocalMemoryPublisher, LocalMemorySource,
    LocalMemorySubscriber,
};
use ruststream::runtime::{IntoSource, Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::{
    AckError, AddressedCopies, AddressesCopies, Bare, Broker, ConnectedBroker, CopyPath, Counted,
    CountedPath, CountsDeliveries, DefaultPublish, FromFramework, Headers, IncomingMessage,
    OutgoingFor, PairError, PublishMessageError, PublishOutcome, PublishPolicy, Publisher,
    RedeliveryAddress, RedeliveryAddressed, Settle, Subscriber, SubscriptionSource,
};

/// What a publish layer fails with.
type BoxError = Box<dyn Error + Send + Sync>;

/// The bus every double sits on.
pub(crate) type Bus = LocalMemoryBroker<4>;

type ConnectedBus = ConnectedLocalMemoryBroker<4>;
type Form = <LocalMemoryPublisher<4> as Publisher>::Payload;

/// Why the restarting mode of [`Moded`] keeps no count, and the way out.
pub(crate) const RESTARTS: &str = "The `restarting` mode starts the count over with each copy. \
                                   Subscribe in the counting mode";

/// Why the fresh mode of [`Moded`] keeps no count, and the way out.
pub(crate) const FRESH: &str = "The `fresh` mode hands an entry out once. Subscribe in the \
                                counting mode, or publish the copies through a publisher that \
                                writes headers";

/// Refuses a message with headers, the way a queue whose envelope has none does.
fn refused() -> io::Error {
    io::Error::other("this queue has no headers")
}

/// A publisher whose envelope is the payload alone.
#[derive(Clone)]
pub(crate) struct BareQueue(LocalMemoryPublisher<4>);

impl Publisher for BareQueue {
    type Payload = Bare<Form>;
    type Error = io::Error;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Bare<Form>>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Bare<Form>> {
        if !msg.headers().is_empty() {
            return Err(PublishMessageError::new(refused()));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }
}

/// The policy of the queue without headers.
#[derive(Clone, Copy, Default)]
pub(crate) struct BarePublish;

impl PublishPolicy<ConnectedBus> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedBus) -> Result<BareQueue, PairError> {
        Ok(BareQueue(LocalMemoryPublish.pair(connected).await?))
    }
}

impl PublishPolicy<ConnectedBare> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedBare) -> Result<BareQueue, PairError> {
        PublishPolicy::<ConnectedBus>::pair(self, &connected.0).await
    }
}

/// A layer that needs headers.
#[derive(Clone)]
pub(crate) struct Trace;

impl PublishLayer for Trace {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        out.headers_mut().insert("trace", "on");
        next.run(out).await
    }
}

/// A publisher that picks the envelope by name: a name starting with `bare.` takes the payload alone.
#[derive(Clone)]
pub(crate) struct ByNameQueue(LocalMemoryPublisher<4>);

impl Publisher for ByNameQueue {
    type Payload = Form;
    type Error = io::Error;
    type Options = ();

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Form>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Form> {
        if !self.carries_headers(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(refused()));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }
}

/// The policy of [`ByNameQueue`].
#[derive(Clone, Copy, Default)]
pub(crate) struct ByNamePublish;

impl PublishPolicy<ConnectedBus> for ByNamePublish {
    type Live = ByNameQueue;

    async fn pair(self, connected: &ConnectedBus) -> Result<ByNameQueue, PairError> {
        Ok(ByNameQueue(LocalMemoryPublish.pair(connected).await?))
    }
}

/// A broker whose default publisher writes no headers.
#[derive(Clone)]
pub(crate) struct BareBroker(pub(crate) Bus);

pub(crate) struct ConnectedBare(ConnectedBus);

impl Broker for BareBroker {
    type Error = LocalMemoryError;
    type Connected = ConnectedBare;

    async fn connect(self) -> Result<ConnectedBare, LocalMemoryError> {
        self.0.connect().await.map(ConnectedBare)
    }
}

impl ConnectedBroker for ConnectedBare {
    type Error = LocalMemoryError;
    type Closed = ClosedLocalMemoryBroker;

    async fn shutdown(self) -> Result<ClosedLocalMemoryBroker, LocalMemoryError> {
        self.0.shutdown().await
    }
}

impl DefaultPublish for ConnectedBare {
    type Policy = BarePublish;
}

/// A broker whose default publisher picks the envelope by name.
#[derive(Clone)]
pub(crate) struct ByNameBroker(pub(crate) Bus);

pub(crate) struct ConnectedByName(ConnectedBus);

impl Broker for ByNameBroker {
    type Error = LocalMemoryError;
    type Connected = ConnectedByName;

    async fn connect(self) -> Result<ConnectedByName, LocalMemoryError> {
        self.0.connect().await.map(ConnectedByName)
    }
}

impl ConnectedBroker for ConnectedByName {
    type Error = LocalMemoryError;
    type Closed = ClosedLocalMemoryBroker;

    async fn shutdown(self) -> Result<ClosedLocalMemoryBroker, LocalMemoryError> {
        self.0.shutdown().await
    }
}

impl DefaultPublish for ConnectedByName {
    type Policy = ByNamePublish;
}

impl PublishPolicy<ConnectedByName> for ByNamePublish {
    type Live = ByNameQueue;

    async fn pair(self, connected: &ConnectedByName) -> Result<ByNameQueue, PairError> {
        PublishPolicy::<ConnectedBus>::pair(self, &connected.0).await
    }
}

impl SubscriptionSource<ConnectedByName> for Jobs {
    type Subscriber = LocalMemorySubscriber<4>;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        self.0
    }

    async fn subscribe(
        self,
        connected: &ConnectedByName,
    ) -> Result<LocalMemorySubscriber<4>, LocalMemoryError> {
        LocalMemorySource::new(self.0).subscribe(&connected.0).await
    }
}

impl RedeliveryAddressed<ConnectedByName> for Jobs {
    fn redelivery_address(
        &self,
        _connected: &ConnectedByName,
    ) -> impl Future<Output = Result<RedeliveryAddress, LocalMemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.0)))
    }
}

/// A queue of [`BareBroker`] or [`ByNameBroker`], whose retries this process publishes back to it.
#[derive(Clone)]
pub(crate) struct Jobs(&'static str);

impl Jobs {
    pub(crate) const fn new(name: &'static str) -> Self {
        Self(name)
    }
}

impl IntoSource for Jobs {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedBare> for Jobs {
    type Subscriber = LocalMemorySubscriber<4>;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        self.0
    }

    async fn subscribe(
        self,
        connected: &ConnectedBare,
    ) -> Result<LocalMemorySubscriber<4>, LocalMemoryError> {
        LocalMemorySource::new(self.0).subscribe(&connected.0).await
    }
}

impl RedeliveryAddressed<ConnectedBare> for Jobs {
    fn redelivery_address(
        &self,
        _connected: &ConnectedBare,
    ) -> impl Future<Output = Result<RedeliveryAddress, LocalMemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.0)))
    }
}

/// A queue of the bus in a mode that keeps no count, although its deliveries report one. Read in
/// batches as well as one at a time.
#[derive(Clone)]
pub(crate) struct Uncounted(&'static str);

impl Uncounted {
    pub(crate) const fn new(name: &'static str) -> Self {
        Self(name)
    }
}

impl IntoSource for Uncounted {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedBus> for Uncounted {
    type Subscriber = LocalMemorySubscriber<4>;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        self.0
    }

    async fn subscribe(
        self,
        connected: &ConnectedBus,
    ) -> Result<LocalMemorySubscriber<4>, LocalMemoryError> {
        LocalMemorySource::new(self.0).subscribe(connected).await
    }
}

impl CountsDeliveries<ConnectedBus> for Uncounted {
    fn uncounted(&self) -> Option<&'static str> {
        Some(RESTARTS)
    }
}

impl RedeliveryAddressed<ConnectedBus> for Uncounted {
    fn redelivery_address(
        &self,
        _connected: &ConnectedBus,
    ) -> impl Future<Output = Result<RedeliveryAddress, LocalMemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.0)))
    }
}

/// Whether the broker counts the deliveries of a [`Moded`] subscription.
/// A queue whose entries are the payload alone.
#[derive(Clone)]
pub(crate) struct Raw(&'static str);

impl Raw {
    pub(crate) const fn new(name: &'static str) -> Self {
        Self(name)
    }
}

impl IntoSource for Raw {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedBus> for Raw {
    type Subscriber = RawSubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        self.0
    }

    async fn subscribe(self, connected: &ConnectedBus) -> Result<RawSubscriber, LocalMemoryError> {
        LocalMemorySource::new(self.0)
            .subscribe(connected)
            .await
            .map(RawSubscriber)
    }
}

impl RedeliveryAddressed<ConnectedBus> for Raw {
    fn redelivery_address(
        &self,
        _connected: &ConnectedBus,
    ) -> impl Future<Output = Result<RedeliveryAddress, LocalMemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.0)))
    }
}

pub(crate) struct RawSubscriber(LocalMemorySubscriber<4>);

impl Subscriber for RawSubscriber {
    type Message = LocalMemoryMessage<4>;
    type Error = <LocalMemorySubscriber<4> as Subscriber>::Error;

    const READS_HEADERS: bool = false;

    fn stream(&mut self) -> impl Stream<Item = Result<LocalMemoryMessage<4>, Self::Error>> + '_ {
        self.0.stream()
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Mode {
    /// Deliveries report the bus's own count, and a delay is held by the delivery itself.
    Counting,
    /// Deliveries report no count.
    Fresh,
    /// Every delivery reports itself as the first one, as where the broker's count belongs to the
    /// copy it reads.
    Restarting,
}

/// A descriptor on the copy path `Path` with a mode that keeps no count.
pub(crate) struct Moded<Path> {
    name: &'static str,
    mode: Mode,
    path: PhantomData<fn() -> Path>,
}

impl<Path> Moded<Path> {
    pub(crate) const fn new(name: &'static str, mode: Mode) -> Self {
        Self {
            name,
            mode,
            path: PhantomData,
        }
    }
}

impl<Path> Clone for Moded<Path> {
    fn clone(&self) -> Self {
        Self::new(self.name, self.mode)
    }
}

impl<Path> IntoSource for Moded<Path> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<Path: CopyPath + 'static> SubscriptionSource<ConnectedBus> for Moded<Path> {
    type Subscriber = ModedSubscriber;
    type Copies = Path;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedBus,
    ) -> Result<ModedSubscriber, LocalMemoryError> {
        Ok(ModedSubscriber {
            inner: LocalMemorySource::new(self.name)
                .subscribe(connected)
                .await?,
            mode: self.mode,
        })
    }
}

impl<Path: CountedPath + 'static> CountsDeliveries<ConnectedBus> for Moded<Path> {
    fn uncounted(&self) -> Option<&'static str> {
        match self.mode {
            Mode::Counting => None,
            Mode::Fresh => Some(FRESH),
            Mode::Restarting => Some(RESTARTS),
        }
    }
}

impl<Path: AddressesCopies + 'static> RedeliveryAddressed<ConnectedBus> for Moded<Path> {
    fn redelivery_address(
        &self,
        _connected: &ConnectedBus,
    ) -> impl Future<Output = Result<RedeliveryAddress, LocalMemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

/// The subscriber of a [`Moded`] descriptor.
pub(crate) struct ModedSubscriber {
    inner: LocalMemorySubscriber<4>,
    mode: Mode,
}

impl Subscriber for ModedSubscriber {
    type Message = ModedMessage;
    type Error = <LocalMemorySubscriber<4> as Subscriber>::Error;

    fn stream(&mut self) -> impl Stream<Item = Result<ModedMessage, Self::Error>> + '_ {
        let mode = self.mode;
        self.inner
            .stream()
            .map(move |item| item.map(|inner| ModedMessage { inner, mode }))
    }
}

/// A delivery of [`ModedSubscriber`].
pub(crate) struct ModedMessage {
    inner: LocalMemoryMessage<4>,
    mode: Mode,
}

impl IncomingMessage for ModedMessage {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &Headers {
        self.inner.headers()
    }

    fn redelivery_count(&self) -> Option<u64> {
        match self.mode {
            Mode::Counting => self.inner.redelivery_count(),
            Mode::Fresh => None,
            Mode::Restarting => Some(1),
        }
    }
}

impl Settle for ModedMessage {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.inner.ack()
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.inner.nack(requeue)
    }

    fn supports_nack_after(&self) -> bool {
        matches!(self.mode, Mode::Counting)
    }

    async fn nack_after(self, delay: Duration) -> Result<(), AckError> {
        let delay = Ticks::try_from(delay).map_err(|_| AckError::Unsupported)?;
        Timer::after(delay).await;
        self.inner.nack(true).await
    }
}
