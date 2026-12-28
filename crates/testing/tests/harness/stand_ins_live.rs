//! Stand-ins beside an app that runs against its broker: what the live harness asks the broker.

use std::error::Error;
use std::future::ready;
use std::sync::{Arc, Mutex};

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher, MemorySubscriber};
use ruststream::testing::{Coordinator, InProcess, TestApp, TestableBroker};
use ruststream::{
    AddressedCopies, ConnectedBroker, DefaultPublish, OutgoingMessage, PairError, RawMessage,
    Subscribe, register_testable_broker,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "audit.orders")]
struct Audited {
    id: u64,
}

/// The names the harness asked the broker to route between.
type Asked = Arc<Mutex<Vec<Vec<String>>>>;

/// An in-memory broker that keeps what its routing was asked with.
struct Routed {
    bus: MemoryBroker,
    asked: Asked,
}

struct ConnectedRouted {
    bus: ConnectedMemoryBroker,
    asked: Asked,
}

impl Broker for Routed {
    type Error = MemoryError;
    type Connected = ConnectedRouted;

    async fn connect(self) -> Result<ConnectedRouted, MemoryError> {
        Ok(ConnectedRouted {
            bus: self.bus.connect().await?,
            asked: self.asked,
        })
    }
}

impl ConnectedBroker for ConnectedRouted {
    type Error = MemoryError;
    type Closed = ();

    async fn shutdown(self) -> Result<(), MemoryError> {
        self.bus.shutdown().await.map(drop)
    }
}

impl Subscribe for ConnectedRouted {
    type Subscriber = MemorySubscriber;
    type Copies = AddressedCopies;

    async fn subscribe(&self, name: &str) -> Result<MemorySubscriber, MemoryError> {
        self.bus.subscribe(name).await
    }
}

/// The plain publisher of the bus.
#[derive(Default)]
struct RoutedPublish;

impl PublishPolicy<ConnectedRouted> for RoutedPublish {
    type Live = MemoryPublisher;

    fn pair(
        self,
        connected: &ConnectedRouted,
    ) -> impl Future<Output = Result<MemoryPublisher, PairError>> {
        ready(Ok(connected.bus.publisher()))
    }
}

impl DefaultPublish for ConnectedRouted {
    type Policy = RoutedPublish;
}

impl TestableBroker for ConnectedRouted {
    fn install_coordinator(&self, coordinator: Coordinator) {
        self.bus.install_coordinator(coordinator);
    }

    fn inject(&self, message: OutgoingMessage<'_>) {
        self.bus.inject(message);
    }

    fn published(&self, name: &str) -> Vec<RawMessage> {
        self.bus.published(name)
    }

    fn routes(&self, destination: &str, subscriptions: &[&str]) -> Vec<usize> {
        self.asked
            .lock()
            .expect("not poisoned")
            .push(subscriptions.iter().map(|&name| name.to_owned()).collect());
        subscriptions
            .iter()
            .enumerate()
            .filter(|(_, name)| **name == destination)
            .map(|(position, _)| position)
            .collect()
    }
}

impl InProcess for Routed {
    async fn connect_in_process(self) -> Result<ConnectedRouted, MemoryError> {
        self.connect().await
    }
}

register_testable_broker!(Routed);

#[subscriber("app")]
async fn audit(audited: &Audited) -> HandlerOutcome {
    let _ = audited.id;
    HandlerOutcome::ack()
}

/// A stand-in opens ahead of the app's subscriptions, and a broker that picks between equal names
/// by that order is told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routes_names_the_subscriptions_in_the_order_they_opened() -> Result<(), Box<dyn Error>> {
    let asked = Asked::default();
    let broker = Routed {
        bus: MemoryBroker::new(),
        asked: Arc::clone(&asked),
    };
    let service =
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| b.include(audit));
    let tb = TestApp::with_live(service, |t| {
        t.broker::<Routed>()
            .receive("stand-in", |_: &Audited| HandlerOutcome::ack());
    })
    .await?;
    tb.broker::<Routed>()
        .message(&Audited { id: 1 })
        .publish()
        .await?;

    let asked = asked.lock().expect("not poisoned").clone();
    let names = asked.last().expect("the harness asked the broker");
    assert_eq!(names, &["stand-in", "app"]);
    tb.shutdown().await?;
    Ok(())
}
