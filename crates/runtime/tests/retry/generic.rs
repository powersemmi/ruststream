//! A service generic over its descriptor, or over the envelope its descriptor reads, mounts it:
//! the copy path the type parameter picks is enough to publish the retry copies.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use crate::common;
use crate::copied_queue::ShapedSubscriber;

use std::future::ready;
use std::marker::PhantomData;
use std::time::Duration;

use common::Order;
use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker};
use ruststream::runtime::{
    AppInfo, Context, Handle, HandlerOutcome, IntoSource, RETRY_COUNT_HEADER, RustStream,
    subscriber,
};
use ruststream::testing::TestApp;
use ruststream::{
    AddressedCopies, AddressesCopies, Bare, RedeliveryAddress, RedeliveryAddressed, Subscribe,
    Subscriber, SubscriptionSource,
};

const RETRY_DELAY: Duration = Duration::from_secs(5);

/// Retries a first delivery and acknowledges its copy.
struct NotYet;

impl Handle<Order> for NotYet {
    fn handle(
        &self,
        _order: &Order,
        _outs: &(),
        ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> + Send {
        ready(match ctx.headers().get_str(RETRY_COUNT_HEADER) {
            None => Err(HandlerOutcome::retry_after(RETRY_DELAY)),
            Some(_) => Ok(()),
        })
    }
}

/// How a descriptor of this broker reads its queue.
trait Envelope: Send + 'static {
    type Addressed: AddressesCopies;
}

#[derive(Debug, Clone)]
struct WithHeaders;

impl Envelope for WithHeaders {
    type Addressed = AddressedCopies;
}

#[derive(Debug, Clone)]
struct PayloadAlone;

impl Envelope for PayloadAlone {
    type Addressed = Bare<AddressedCopies>;
}

#[derive(Debug)]
struct EnvelopeQueue<Env> {
    name: &'static str,
    envelope: PhantomData<fn() -> Env>,
}

impl<Env> EnvelopeQueue<Env> {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            envelope: PhantomData,
        }
    }
}

impl<Env> Clone for EnvelopeQueue<Env> {
    fn clone(&self) -> Self {
        Self::new(self.name)
    }
}

impl<Env> IntoSource for EnvelopeQueue<Env> {
    type Source = Self;

    fn into_source(self) -> Self {
        self
    }
}

impl<C, Env> SubscriptionSource<C> for EnvelopeQueue<Env>
where
    C: Subscribe,
    C::Subscriber: Subscriber,
    Env: Envelope,
{
    type Subscriber = ShapedSubscriber<C::Subscriber>;
    type Copies = Env::Addressed;

    fn name(&self) -> &str {
        self.name
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(ShapedSubscriber(connected.subscribe(self.name).await?))
    }
}

impl<C, Env> RedeliveryAddressed<C> for EnvelopeQueue<Env>
where
    C: Subscribe,
    C::Subscriber: Subscriber,
    Env: Envelope,
{
    fn redelivery_address(
        &self,
        _connected: &C,
    ) -> impl Future<Output = Result<RedeliveryAddress, C::Error>> {
        ready(Ok(RedeliveryAddress::new(self.name)))
    }
}

/// A service that takes whichever addressed descriptor its caller hands it.
fn service<S>(source: S) -> RustStream
where
    S: RedeliveryAddressed<ConnectedMemoryBroker>
        + IntoSource<Source = S>
        + Clone
        + Send
        + Sync
        + 'static,
{
    RustStream::new(AppInfo::new("generic", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber(source, NotYet).build())
    })
}

/// A service generic over the envelope of the queue it reads.
fn envelope_service<Env: Envelope>(name: &'static str) -> RustStream {
    let source = EnvelopeQueue::<Env>::new(name);
    RustStream::new(AppInfo::new("generic", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber(source, NotYet).build())
    })
}

/// One delivery, its retry, and the copy that reaches the subscription again.
async fn retries_once(app: RustStream, name: &str) {
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Order { id: 1 })
        .to(name)
        .publish()
        .await
        .expect("publish");
    tb.advance(RETRY_DELAY).await.expect("settle");

    tb.broker::<MemoryBroker>()
        .subscriber(name)
        .assert_called(2);
}

#[tokio::test(start_paused = true)]
async fn a_service_generic_over_its_descriptor_publishes_the_retry_copy() {
    let source = EnvelopeQueue::<WithHeaders>::new("generic");
    retries_once(service(source), "generic").await;
}

#[tokio::test(start_paused = true)]
async fn a_descriptor_generic_over_its_envelope_publishes_the_retry_copy() {
    retries_once(envelope_service::<WithHeaders>("headed"), "headed").await;
    retries_once(envelope_service::<PayloadAlone>("alone"), "alone").await;
}
