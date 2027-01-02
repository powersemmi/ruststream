//! A publisher whose envelope holds the payload alone, with its policy.

use std::io;

use ruststream::memory::{ConnectedMemoryBroker, MemoryPublish, MemoryPublisher};
use ruststream::{
    Bare, BytesMut, FromFramework, OutgoingMessage, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher, Take,
};

pub(crate) const NO_ROOM: &str = "the queue has no room for headers";

/// A publisher whose envelope is the payload alone: a message with headers is refused.
#[derive(Clone)]
pub(crate) struct BareQueue(MemoryPublisher);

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
        if !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::Error::other(NO_ROOM)));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct BarePublish;

impl PublishPolicy<ConnectedMemoryBroker> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedMemoryBroker) -> Result<BareQueue, PairError> {
        Ok(BareQueue(MemoryPublish.pair(connected).await?))
    }
}
