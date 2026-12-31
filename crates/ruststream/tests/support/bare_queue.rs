//! A broker whose envelope has no headers, and the two publish policies the retry snapshots mount.

// Each case includes the whole file and names only its part of it.
#![allow(dead_code)]

use std::io;

use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryPublish, MemoryPublisher,
    MemorySubscriber,
};
use ruststream::{
    AddressedCopies, Bare, Broker, BytesMut, ConnectedBroker, DefaultPublish, FromFramework,
    OutgoingMessage, PairError, PublishMessageError, PublishOutcome, PublishPolicy, Publisher,
    RedeliveryAddress, RedeliveryAddressed, Subscribe, SubscriptionSource, Take,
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
