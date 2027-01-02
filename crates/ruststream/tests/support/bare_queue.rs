//! A broker whose envelope has no headers, and what the snapshots mount beside it.

// Each case includes the whole file and names only its part of it.
#![allow(dead_code)]

use std::error::Error;
use std::io;

use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryPublish, MemoryPublisher,
    MemorySubscriber,
};
use ruststream::runtime::{IntoSource, Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::{
    AddressedCopies, Bare, Broker, BytesMut, ConnectedBroker, Counted, CountsDeliveries,
    DefaultPublish, FromFramework, Lend, OutgoingMessage, PairError, PublishMessageError,
    PublishOutcome, PublishPolicy, Publisher, RedeliveryAddress, RedeliveryAddressed, Subscribe,
    SubscriptionSource, Take,
};

/// A publisher whose envelope is the payload alone.
#[derive(Clone)]
pub struct BareQueue(MemoryPublisher);

impl Publisher for BareQueue {
    type Payload = Bare<Take>;
    type Error = io::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Bare<Take>> {
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }
}

/// The policy of the queue without headers.
#[derive(Clone, Copy, Default)]
pub struct BarePublish;

impl PublishPolicy<ConnectedMemoryBroker> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<BareQueue, PairError> {
        Ok(BareQueue(MemoryPublish.pair(connected).await?))
    }
}

impl PublishPolicy<ConnectedBare> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedBare) -> Result<BareQueue, PairError> {
        PublishPolicy::<ConnectedMemoryBroker>::pair(self, &connected.0).await
    }
}

/// The policy of a queue with headers on the same broker.
#[derive(Clone, Copy, Default)]
pub struct HeaderedPublish;

impl PublishPolicy<ConnectedBare> for HeaderedPublish {
    type Live = MemoryPublisher;

    async fn pair(self, connected: &ConnectedBare) -> Result<MemoryPublisher, PairError> {
        MemoryPublish.pair(&connected.0).await
    }
}

/// A broker whose default publisher writes no headers.
#[derive(Clone, Default)]
pub struct BareBroker(MemoryBroker);

pub struct ConnectedBare(ConnectedMemoryBroker);

impl Broker for BareBroker {
    type Error = MemoryError;
    type Connected = ConnectedBare;

    async fn connect(self) -> Result<ConnectedBare, MemoryError> {
        self.0.connect().await.map(ConnectedBare)
    }
}

impl ConnectedBroker for ConnectedBare {
    type Error = MemoryError;
    type Closed = <ConnectedMemoryBroker as ConnectedBroker>::Closed;

    async fn shutdown(self) -> Result<Self::Closed, MemoryError> {
        self.0.shutdown().await
    }
}

impl DefaultPublish for ConnectedBare {
    type Policy = BarePublish;
}

impl Subscribe for ConnectedBare {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<MemorySubscriber, MemoryError> {
        self.0.subscribe(name).await
    }
}

/// A publisher that only reads the payload, under headers. No test sends through it.
#[derive(Clone)]
pub struct LendQueue;

impl Publisher for LendQueue {
    type Payload = Lend;
    type Error = io::Error;
    type Options = ();

    async fn send<'msg>(
        &self,
        _msg: OutgoingMessage<'msg, &'msg [u8]>,
        _options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Lend> {
        Err(PublishMessageError::new(io::Error::other(
            "nothing is sent",
        )))
    }
}

/// The policy of [`LendQueue`].
#[derive(Clone, Copy, Default)]
pub struct LendPublish;

impl PublishPolicy<ConnectedLend> for LendPublish {
    type Live = LendQueue;

    async fn pair(self, _: &ConnectedLend) -> Result<LendQueue, PairError> {
        Ok(LendQueue)
    }
}

/// A broker whose default publisher declares [`Lend`].
#[derive(Clone, Default)]
pub struct LendBroker(MemoryBroker);

pub struct ConnectedLend(ConnectedMemoryBroker);

impl Broker for LendBroker {
    type Error = MemoryError;
    type Connected = ConnectedLend;

    async fn connect(self) -> Result<ConnectedLend, MemoryError> {
        self.0.connect().await.map(ConnectedLend)
    }
}

impl ConnectedBroker for ConnectedLend {
    type Error = MemoryError;
    type Closed = <ConnectedMemoryBroker as ConnectedBroker>::Closed;

    async fn shutdown(self) -> Result<Self::Closed, MemoryError> {
        self.0.shutdown().await
    }
}

impl DefaultPublish for ConnectedLend {
    type Policy = LendPublish;
}

impl Subscribe for ConnectedLend {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<MemorySubscriber, MemoryError> {
        self.0.subscribe(name).await
    }
}

/// A queue of [`BareBroker`], whose retries this process publishes back to it.
#[derive(Clone)]
pub struct Jobs;

impl SubscriptionSource<ConnectedBare> for Jobs {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        "jobs"
    }

    async fn subscribe(self, connected: &ConnectedBare) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "jobs").await
    }
}

impl RedeliveryAddressed<ConnectedBare> for Jobs {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedBare,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("jobs"))
    }
}

/// A list of [`MemoryBroker`] whose entries are the payload alone, under a default publisher that
/// writes headers.
#[derive(Clone)]
pub struct PlainList;

impl SubscriptionSource<ConnectedMemoryBroker> for PlainList {
    type Subscriber = MemorySubscriber;
    type Copies = Bare<AddressedCopies>;

    fn name(&self) -> &str {
        "plain"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "plain").await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for PlainList {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("plain"))
    }
}

/// A queue of [`MemoryBroker`] that keeps no count of its deliveries, under a default publisher
/// that writes headers.
#[derive(Clone)]
pub struct Orders;

impl IntoSource for Orders {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Orders {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    fn name(&self) -> &str {
        "orders"
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "orders").await
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Orders {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("orders"))
    }
}

/// A queue of [`BareBroker`] whose broker counts the deliveries itself.
#[derive(Clone)]
pub struct CountedJobs;

impl SubscriptionSource<ConnectedBare> for CountedJobs {
    type Subscriber = MemorySubscriber;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        "counted"
    }

    async fn subscribe(self, connected: &ConnectedBare) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "counted").await
    }
}

impl CountsDeliveries<ConnectedBare> for CountedJobs {
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

impl RedeliveryAddressed<ConnectedBare> for CountedJobs {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedBare,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("counted"))
    }
}

/// A publish layer that writes a header.
#[derive(Clone)]
pub struct Trace;

impl PublishLayer for Trace {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("trace", "on");
        next.run(out).await
    }
}
