//! A header layer on the chain over a reply sent to a queue without headers.

use std::io;

use ruststream::codec::PostcardCodec;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryPublish, LocalMemoryPublisher,
    LocalMemorySource,
};
use ruststream::runtime::{
    BoxError, EmbeddedApp, Mounts, Outgoing, PublishLayer, PublishNext, PublishPipeline,
};
use ruststream::{
    Bare, Deserialized, FromFramework, Outgoing, OutgoingFor, PairError, PublishMessageError,
    PublishOutcome, PublishPolicy, Publisher, subscriber,
};
use serde::Serialize;

type Form = <LocalMemoryPublisher<4> as Publisher>::Payload;

/// A publisher whose envelope is the payload alone.
#[derive(Clone)]
struct BareQueue(LocalMemoryPublisher<4>);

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
        self.0
            .send(msg, options, by)
            .await
            .map_err(|_| PublishMessageError::new(io::ErrorKind::BrokenPipe.into()))
    }
}

#[derive(Clone, Copy, Default)]
struct BarePublish;

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for BarePublish {
    type Live = BareQueue;

    async fn pair(self, connected: &ConnectedLocalMemoryBroker<4>) -> Result<BareQueue, PairError> {
        Ok(BareQueue(LocalMemoryPublish.pair(connected).await?))
    }
}

/// A layer that needs headers.
#[derive(Clone)]
struct Trace;

impl PublishLayer for Trace {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), BoxError> {
        out.headers_mut().insert("trace", "on")?;
        next.run(out).await
    }
}

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[derive(Serialize, Outgoing)]
struct Receipt {
    bytes: usize,
}

#[subscriber(LocalMemorySource::new("jobs"), reply("receipts"))]
async fn answer(job: &Job<'_>) -> Receipt {
    Receipt { bytes: job.0.len() }
}

fn app(bus: LocalMemoryBroker<4>) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.publish_layer(Trace)
            .include(answer)
            .out_reply(BarePublish)
            .codec(PostcardCodec)
    })
}

fn main() {}
