//! The registrations that look like the uncounted ones and have a source of the count: every one
//! of them compiles.

use std::convert::Infallible;

use ruststream::memory::{MemoryBroker, MemoryError, MemorySubscriber};
use ruststream::runtime::{AppInfo, HandlerOutcome, Router, RouterDef, RustStream};
use ruststream::{
    AddressedCopies, Bare, Broker, BrokerMoves, ConnectedBroker, Counted, RedeliveryAddress,
    RedeliveryAddressed, Subscribe, SubscriptionSource, nonzero, subscriber, CountsDeliveries,
};
use serde::Deserialize;

#[path = "../../support/bare_queue.rs"]
mod bare_queue;

use bare_queue::{BareBroker, ConnectedBare, HeaderedPublish, Jobs};

#[derive(Deserialize)]
struct Order {
    id: u32,
}

/// A stream whose read mode decides whether the broker counts its deliveries.
#[derive(Clone)]
struct Stream(Read);

#[derive(Clone)]
enum Read {
    Group,
    Tail,
}

impl Stream {
    const fn group() -> Self {
        Self(Read::Group)
    }

    const fn tail() -> Self {
        Self(Read::Tail)
    }
}

impl SubscriptionSource<ConnectedBare> for Stream {
    type Subscriber = MemorySubscriber;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        "stream"
    }

    async fn subscribe(self, connected: &ConnectedBare) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "stream").await
    }
}

impl CountsDeliveries<ConnectedBare> for Stream {
    fn uncounted(&self) -> Option<&'static str> {
        match self.0 {
            Read::Group => None,
            Read::Tail => Some("a tail read keeps no count"),
        }
    }
}

impl RedeliveryAddressed<ConnectedBare> for Stream {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedBare,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("stream"))
    }
}

/// A stream whose entries are the payload alone, with the same two read modes.
#[derive(Clone)]
struct BareStream(Read);

impl BareStream {
    const fn group() -> Self {
        Self(Read::Group)
    }

    const fn tail() -> Self {
        Self(Read::Tail)
    }
}

impl SubscriptionSource<ConnectedBare> for BareStream {
    type Subscriber = MemorySubscriber;
    type Copies = Counted<Bare<AddressedCopies>>;

    fn name(&self) -> &str {
        "entries"
    }

    async fn subscribe(self, connected: &ConnectedBare) -> Result<MemorySubscriber, MemoryError> {
        Subscribe::subscribe(connected, "entries").await
    }
}

impl CountsDeliveries<ConnectedBare> for BareStream {
    fn uncounted(&self) -> Option<&'static str> {
        match self.0 {
            Read::Group => None,
            Read::Tail => Some("a tail read keeps no count"),
        }
    }
}

impl RedeliveryAddressed<ConnectedBare> for BareStream {
    async fn redelivery_address(
        &self,
        _connected: &ConnectedBare,
    ) -> Result<RedeliveryAddress, MemoryError> {
        Ok(RedeliveryAddress::new("entries"))
    }
}

/// A broker that names no default publish policy.
struct SilentBroker;

struct ConnectedSilent;

impl Broker for SilentBroker {
    type Error = Infallible;
    type Connected = ConnectedSilent;

    async fn connect(self) -> Result<ConnectedSilent, Infallible> {
        Ok(ConnectedSilent)
    }
}

impl ConnectedBroker for ConnectedSilent {
    type Error = Infallible;
    type Closed = ();

    async fn shutdown(self) -> Result<(), Infallible> {
        Ok(())
    }
}

/// A queue the broker itself moves a spent delivery out of.
#[derive(Clone)]
struct Managed;

impl SubscriptionSource<ConnectedSilent> for Managed {
    type Subscriber = MemorySubscriber;
    type Copies = BrokerMoves;

    fn name(&self) -> &str {
        "managed"
    }

    async fn subscribe(self, _: &ConnectedSilent) -> Result<MemorySubscriber, Infallible> {
        std::future::pending().await
    }
}

#[subscriber(Stream::group())]
async fn grouped(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(Stream::tail())]
async fn tailed(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(Jobs {})]
async fn work(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(BareStream::group())]
async fn grouped_bare(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(BareStream::tail())]
async fn tailed_bare(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber("orders")]
async fn orders(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

#[subscriber(Managed {})]
async fn managed(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

/// The publisher of the copies replaced inside the chain, and after the declaration committed.
fn replaced() -> impl RouterDef<BareBroker> {
    Router::<BareBroker>::new()
        .include(work)
        .max_attempts(nonzero!(3u32))
        .out_retry(HeaderedPublish)
        .include(work)
        .max_attempts(nonzero!(3u32))
        .dead_letter("jobs.dlq")
        .build()
        .out_retry(HeaderedPublish)
        .build()
}

fn main() {
    let info = || AppInfo::new("app", "0.1.0");
    let _counted = RustStream::new(info()).with_broker(BareBroker::default(), |b| {
        b.include(grouped)
            .max_attempts(nonzero!(3u32))
            .dead_letter("stream.dlq")
            .include(tailed)
            .max_attempts(nonzero!(3u32))
            .dead_letter("stream.dlq")
    });
    let _replaced = RustStream::new(info()).with_broker(BareBroker::default(), |b| {
        b.include_router(replaced())
    });
    let _undeclared = RustStream::new(info()).with_broker(BareBroker::default(), |b| {
        b.include(work)
    });
    // The deliveries are the payload alone, under the bare default and under a publisher with
    // headers; the broker counts them, in one mode of the descriptor.
    let _bare_counted = RustStream::new(info()).with_broker(BareBroker::default(), |b| {
        b.include(grouped_bare)
            .max_attempts(nonzero!(3u32))
            .dead_letter("entries.dlq")
            .include(tailed_bare)
            .max_attempts(nonzero!(3u32))
            .out_retry(HeaderedPublish)
    });
    let _headers = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(orders)
            .max_attempts(nonzero!(3u32))
            .dead_letter("orders.dlq")
    });
    let _managed = RustStream::new(info()).with_broker(SilentBroker, |b| {
        b.include(managed)
            .max_attempts(nonzero!(3u32))
            .dead_letter("managed.dlq")
    });
}
