//! The `.error` continuation of a `HandlerOutcome`: what a handler learns when a publish the
//! runtime makes for its outcome fails, and what happens to a failure nobody asked about.
//!
//! The broker is the in-memory one with its native delayed redelivery taken away, which puts the
//! runtime on the copy path. A publish fails there because a publish layer refuses it, or because
//! the publisher it goes through is down. This module holds what the parts share.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
#![cfg(all(feature = "json", feature = "tokio"))]

mod failure;
mod precedence;
mod replies;

use std::error::Error;
use std::future::ready;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, LogMode};
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};

use ruststream::{
    BrokerMoves, Lend, OutgoingMessage, PairError, Subscribe, Subscriber, SubscriptionSource,
};
use ruststream_core::{FromFramework, PublishMessageError, PublishOutcome};
use serde::{Deserialize, Serialize};

pub(crate) const RETRY_DELAY: Duration = Duration::from_secs(5);

/// The job the handlers receive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema, Outgoing)]
pub(crate) struct Job {
    pub(crate) id: u32,
}

/// What the `.error` continuation sends to the alert subject.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema, Outgoing)]
struct Alert {
    destination: String,
    error: String,
    bytes: usize,
}

/// What the handlers' `.error` continuations recorded, in the app's state.
#[derive(Clone, Default, FromRef)]
struct Lost {
    alerts: Arc<Mutex<Vec<Alert>>>,
}

/// A broker that refuses the publishes to the named destinations and takes every other.
#[derive(Clone, Copy)]
pub(crate) struct RefuseNamed(pub(crate) &'static [&'static str]);

impl PublishLayer for RefuseNamed {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if self.0.contains(&out.name()) {
            return Err(io::Error::other("broker down").into());
        }
        next.run(out).await
    }
}

/// What the broker said: the publish pipeline wraps the error of a copy it refused.
pub(crate) fn cause(error: &(dyn Error + Send + Sync + 'static)) -> String {
    let mut cause: &dyn Error = error;
    while let Some(source) = cause.source() {
        cause = source;
    }
    cause.to_string()
}

/// A publisher whose broker is down: every publish fails, and it only reads the bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Down;

impl Publisher for Down {
    type Payload = Lend;
    type Error = io::Error;
    type Options = ();

    fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, &'msg [u8]>,
        _options: Option<&()>,
        _by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, io::Error, Lend>> {
        ready(Err(PublishMessageError::with_message(
            io::Error::other("broker down"),
            msg,
        )))
    }
}

/// The policy that pairs into [`Down`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct DownPublish;

impl<Log: LogMode> PublishPolicy<ConnectedMemoryBroker<Log>> for DownPublish {
    type Live = Down;

    fn pair(
        self,
        _connected: &ConnectedMemoryBroker<Log>,
    ) -> impl Future<Output = Result<Down, PairError>> {
        ready(Ok(Down))
    }
}

/// What the `.then` and `.error` continuations of the pair handlers recorded, in order.
#[derive(Clone, Default, FromRef)]
struct Events {
    log: Arc<Mutex<Vec<String>>>,
}

impl Events {
    fn told(&self) -> Vec<String> {
        self.log.lock().expect("log").clone()
    }
}

/// A subscription whose broker retries and dead-letters natively.
#[derive(Debug, Clone)]
pub(crate) struct ManagedQueue {
    pub(crate) name: &'static str,
}

impl<C: Subscribe> SubscriptionSource<C> for ManagedQueue
where
    C::Subscriber: Subscriber,
{
    type Subscriber = C::Subscriber;
    type Copies = BrokerMoves;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        connected.subscribe(self.name).await
    }
}
