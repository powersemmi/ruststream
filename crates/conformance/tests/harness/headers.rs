//! What a subscription says of headers, held by the ladder checks, and followed by the retry ones.

// The wrappers are awaited on the caller's task, so their futures need not be `Send`.
#![allow(clippy::future_not_send)]

use std::{marker::PhantomData, time::Duration};

use futures::{Stream, StreamExt};
use ruststream::conformance::{harness, retry};
use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker, MemorySource, MemorySubscriber};
use ruststream::{
    AckError, AddressedCopies, ConnectedBroker, Counted, CountsDeliveries, Headers,
    IncomingMessage, RedeliveryAddress, RedeliveryAddressed, Settle, Subscriber,
    SubscriptionSource,
};
use ruststream_core::MaybeSend;
use ruststream_memory::local::{ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemorySource};

/// A subscription's format: what it says of headers, and whether its deliveries carry them.
trait Format: 'static {
    const SAYS: bool;
    const CARRIES: bool;
}

/// A format with room for headers.
struct Headed;
/// The payload alone.
struct Plain;
/// Flawed: says it reads headers and drops them.
struct Dropping;
/// Flawed: says it reads none and hands them out.
struct Leaking;

impl Format for Headed {
    const SAYS: bool = true;
    const CARRIES: bool = true;
}

impl Format for Plain {
    const SAYS: bool = false;
    const CARRIES: bool = false;
}

impl Format for Dropping {
    const SAYS: bool = true;
    const CARRIES: bool = false;
}

impl Format for Leaking {
    const SAYS: bool = false;
    const CARRIES: bool = true;
}

/// One broker's descriptor, read in the format `F`.
struct Formatted<F, Src>(Src, PhantomData<fn() -> F>);

impl<F, Src> Formatted<F, Src> {
    const fn new(source: Src) -> Self {
        Self(source, PhantomData)
    }
}

impl<F, Src: Clone> Clone for Formatted<F, Src> {
    fn clone(&self) -> Self {
        Self::new(self.0.clone())
    }
}

struct FormattedSubscriber<F, Sub>(Sub, PhantomData<fn() -> F>);

struct Framed<F, M> {
    inner: M,
    none: Headers,
    format: PhantomData<fn() -> F>,
}

impl<F: Format, C: ConnectedBroker, Src: SubscriptionSource<C>> SubscriptionSource<C>
    for Formatted<F, Src>
{
    type Subscriber = FormattedSubscriber<F, Src::Subscriber>;
    type Copies = Src::Copies;

    fn name(&self) -> &str {
        self.0.name()
    }

    async fn subscribe(self, connected: &C) -> Result<Self::Subscriber, C::Error> {
        Ok(FormattedSubscriber(
            self.0.subscribe(connected).await?,
            PhantomData,
        ))
    }
}

impl<F, C, Src> RedeliveryAddressed<C> for Formatted<F, Src>
where
    F: Format,
    C: ConnectedBroker,
    Src: RedeliveryAddressed<C> + Sync,
{
    async fn redelivery_address(&self, connected: &C) -> Result<RedeliveryAddress, C::Error> {
        self.0.redelivery_address(connected).await
    }
}

impl<F: Format, Sub: Subscriber> Subscriber for FormattedSubscriber<F, Sub> {
    type Message = Framed<F, Sub::Message>;
    type Error = Sub::Error;

    const READS_HEADERS: bool = F::SAYS;

    fn stream(
        &mut self,
    ) -> impl Stream<Item = Result<Self::Message, Self::Error>> + MaybeSend + '_ {
        self.0.stream().map(|item| {
            item.map(|inner| Framed {
                inner,
                none: Headers::new(),
                format: PhantomData,
            })
        })
    }
}

impl<F: Format, M: IncomingMessage> IncomingMessage for Framed<F, M> {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &Headers {
        if F::CARRIES {
            self.inner.headers()
        } else {
            &self.none
        }
    }
}

impl<F: Format, M: Settle> Settle for Framed<F, M> {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> + MaybeSend {
        self.inner.ack()
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> + MaybeSend {
        self.inner.nack(requeue)
    }

    fn supports_nack_after(&self) -> bool {
        self.inner.supports_nack_after()
    }

    fn nack_after(self, delay: Duration) -> impl Future<Output = Result<(), AckError>> + MaybeSend {
        self.inner.nack_after(delay)
    }
}

/// A descriptor that declares a count and names its mode as one that keeps none.
struct Uncounted<F>(Formatted<F, MemorySource>);

impl<F: Format> SubscriptionSource<ConnectedMemoryBroker> for Uncounted<F> {
    type Subscriber = FormattedSubscriber<F, MemorySubscriber>;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        SubscriptionSource::<ConnectedMemoryBroker>::name(&self.0)
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<Self::Subscriber, <ConnectedMemoryBroker as ConnectedBroker>::Error> {
        self.0.subscribe(connected).await
    }
}

impl<F: Format> CountsDeliveries<ConnectedMemoryBroker> for Uncounted<F> {
    fn uncounted(&self) -> Option<&'static str> {
        Some("this mode keeps no count")
    }
}

async fn ladder_in<F: Format>() {
    Box::pin(harness::lifecycle(
        MemoryBroker::new,
        |name| Formatted::<F, _>::new(MemorySource::new(name)),
        ConnectedMemoryBroker::publisher,
    ))
    .await;
}

async fn local_ladder_in<F: Format>() {
    harness::local_lifecycle(
        LocalMemoryBroker::<16>::new,
        |name| Formatted::<F, _>::new(LocalMemorySource::new(name)),
        |connected: &ConnectedLocalMemoryBroker<16>| connected.publisher(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_with_two_formats_passes_the_ladder_in_both() {
    ladder_in::<Headed>().await;
    ladder_in::<Plain>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "must arrive byte for byte")]
async fn a_subscription_that_drops_the_headers_it_says_it_reads_fails() {
    ladder_in::<Dropping>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "says it reads no headers, and the delivery carries")]
async fn a_subscription_that_hands_out_the_headers_it_says_it_does_not_read_fails() {
    ladder_in::<Leaking>().await;
}

#[tokio::test]
async fn a_local_broker_with_two_formats_passes_the_ladder_in_both() {
    local_ladder_in::<Headed>().await;
    local_ladder_in::<Plain>().await;
}

#[tokio::test]
#[should_panic(expected = "says it reads headers, and the delivery came without")]
async fn a_local_subscription_that_drops_the_headers_it_says_it_reads_fails() {
    local_ladder_in::<Dropping>().await;
}

#[tokio::test]
#[should_panic(expected = "says it reads no headers, and the delivery carries")]
async fn a_local_subscription_that_hands_out_headers_it_says_it_does_not_read_fails() {
    local_ladder_in::<Leaking>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_copy_of_a_headerless_format_owes_no_header() {
    harness::redelivery_address(
        MemoryBroker::new,
        |name| Formatted::<Plain, _>::new(MemorySource::new(name)),
        ConnectedMemoryBroker::publisher,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncounted_headerless_format_owes_no_count() {
    retry::counted(
        MemoryBroker::new,
        |name| Uncounted::<Plain>(Formatted::new(MemorySource::new(name))),
        ConnectedMemoryBroker::publisher,
    )
    .await;
}
