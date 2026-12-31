//! Doubles over the local bus for publishers whose envelope has no headers.

// Each binary and snapshot includes the whole file and names only its part of it.
#![allow(dead_code)]

use std::error::Error;
use std::io;

use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryPublish, LocalMemoryPublisher,
};
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::{
    Bare, FromFramework, OutgoingFor, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher,
};

/// The bus every double sits on.
pub(crate) type Bus = LocalMemoryBroker<8>;

type ConnectedBus = ConnectedLocalMemoryBroker<8>;
type Form = <LocalMemoryPublisher<8> as Publisher>::Payload;

/// Refuses a message with headers, the way a queue whose envelope has none does.
fn refused() -> io::Error {
    io::Error::other("this queue has no headers")
}

/// A publisher whose envelope is the payload alone.
#[derive(Clone)]
pub(crate) struct BareQueue(LocalMemoryPublisher<8>);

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

/// A publisher that picks the envelope by name: a name starting with `bare.` takes the payload alone.
#[derive(Clone)]
pub(crate) struct ByNameQueue(LocalMemoryPublisher<8>);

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

/// A layer that needs headers.
#[derive(Clone)]
pub(crate) struct Trace;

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
