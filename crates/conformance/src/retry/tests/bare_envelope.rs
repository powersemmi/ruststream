//! [`redelivery_address`] over publishers whose envelope has no headers, and against doubles that
//! say the wrong thing about their envelope.

use std::convert::Infallible;
use std::future::ready;
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryMessage, MemoryPublisher, MemorySource,
    MemorySubscriber,
};
use ruststream_core::{
    AckError, AddressedCopies, Bare, BytesMut, FromFramework, HeaderMap, IncomingMessage,
    OutgoingMessage, PublishOutcome, Publisher, RedeliveryAddress, RedeliveryAddressed, Settle,
    Subscribe, Subscriber, SubscriptionSource, Take,
};
use ruststream_runtime::RETRY_COUNT_HEADER;

use super::{Counting, Probe, Reading, redelivery_address};

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_publisher_passes() {
    redelivery_address(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |connected| BareBus(connected.publisher(), Fault::None),
    )
    .await;
}

/// Without a native delay the runtime's copy is a new message, whose count starts at one.
#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_copy_to_a_broker_without_native_delay_passes() {
    redelivery_address(
        MemoryBroker::new,
        |name| Probe::new(name, Reading::Own, Counting::Honest),
        |connected| BareBus(connected.publisher(), Fault::None),
    )
    .await;
}

/// The other way to say it: the publisher picks the envelope by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_bare_by_name_passes() {
    redelivery_address(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |connected| RefusesHeaders(connected.publisher(), false),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "a publisher whose envelope has no headers declares `type Payload")]
async fn an_undeclared_publisher_that_refuses_headers_fails() {
    redelivery_address(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |connected| RefusesHeaders(connected.publisher(), true),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "as payload alone failed")]
async fn a_bare_publisher_that_refuses_the_payload_fails() {
    redelivery_address(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |connected| BareBus(connected.publisher(), Fault::Refuses),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "came back with x-ruststream-retry-count")]
async fn a_bare_copy_that_gains_a_retry_count_fails() {
    redelivery_address(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |connected| BareBus(connected.publisher(), Fault::Counts),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "certain for every destination")]
async fn a_bare_publisher_that_claims_headers_by_name_fails() {
    redelivery_address(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |connected| BareBus(connected.publisher(), Fault::ClaimsHeaders),
    )
    .await;
}

/// The publisher writes headers, and the subscription hands out the payload alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_that_reads_the_payload_alone_passes_with_a_publisher_of_headers() {
    for native_delay in [true, false] {
        redelivery_address(
            MemoryBroker::new,
            |name| PayloadAlone {
                name: name.to_owned(),
                native_delay,
                leaks: false,
            },
            ConnectedMemoryBroker::publisher,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "came back with x-ruststream-retry-count")]
async fn a_bare_subscription_that_hands_out_the_retry_count_fails() {
    redelivery_address(
        MemoryBroker::new,
        |name| PayloadAlone {
            name: name.to_owned(),
            native_delay: true,
            leaks: true,
        },
        ConnectedMemoryBroker::publisher,
    )
    .await;
}

/// A descriptor whose subscription reads the payload alone.
#[derive(Debug, Clone)]
struct PayloadAlone {
    name: String,
    /// Whether its deliveries hold a delay themselves.
    native_delay: bool,
    /// Hands the headers out against the declared path.
    leaks: bool,
}

impl SubscriptionSource<ConnectedMemoryBroker> for PayloadAlone {
    type Subscriber = PayloadAloneSubscriber;
    type Copies = Bare<AddressedCopies>;

    fn name(&self) -> &str {
        &self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<PayloadAloneSubscriber, MemoryError> {
        let inner = Subscribe::subscribe(connected, &self.name).await?;
        Ok(PayloadAloneSubscriber {
            inner,
            source: self,
        })
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for PayloadAlone {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name.clone())))
    }
}

struct PayloadAloneSubscriber {
    inner: MemorySubscriber,
    source: PayloadAlone,
}

impl Subscriber for PayloadAloneSubscriber {
    type Message = PayloadAloneMessage;
    type Error = Infallible;

    fn stream(
        &mut self,
    ) -> impl Stream<Item = Result<PayloadAloneMessage, Infallible>> + Send + '_ {
        let (native_delay, leaks) = (self.source.native_delay, self.source.leaks);
        self.inner.stream().map(move |item| {
            item.map(|inner| PayloadAloneMessage {
                inner,
                native_delay,
                leaks,
            })
        })
    }
}

struct PayloadAloneMessage {
    inner: MemoryMessage,
    native_delay: bool,
    leaks: bool,
}

static NO_HEADERS: HeaderMap = HeaderMap::new();

impl IncomingMessage for PayloadAloneMessage {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        if self.leaks {
            self.inner.headers()
        } else {
            &NO_HEADERS
        }
    }

    fn redelivery_count(&self) -> Option<u64> {
        self.inner.redelivery_count()
    }
}

impl Settle for PayloadAloneMessage {
    async fn ack(self) -> Result<(), AckError> {
        self.inner.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        self.inner.nack(requeue).await
    }

    fn supports_nack_after(&self) -> bool {
        self.native_delay
    }

    async fn nack_after(self, delay: Duration) -> Result<(), AckError> {
        self.inner.nack_after(delay).await
    }
}

/// How a [`BareBus`] is broken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// Every publish fails.
    Refuses,
    /// A retry count appears on what was sent without one.
    Counts,
    /// `carries_headers` answers `true` against the declared form.
    ClaimsHeaders,
}

/// The in-memory bus behind a publisher that declares an envelope without headers.
#[derive(Clone)]
struct BareBus(MemoryPublisher, Fault);

impl Publisher for BareBus {
    type Payload = Bare<Take>;
    type Error = MemoryError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, MemoryError, Bare<Take>> {
        if self.1 == Fault::Refuses {
            return Err(MemoryError::ShutDown.into());
        }
        let (name, payload, _) = msg.into_parts();
        let mut headers = HeaderMap::new();
        if self.1 == Fault::Counts {
            headers.insert(RETRY_COUNT_HEADER, "1");
        }
        self.0
            .send(
                OutgoingMessage::produced(name, payload).with_headers(headers),
                options,
                by,
            )
            .await
    }

    fn carries_headers(&self, _destination: &str) -> bool {
        self.1 == Fault::ClaimsHeaders
    }
}

/// A publisher that refuses a message with headers, answering `.1` when asked whether it keeps
/// them.
#[derive(Clone)]
struct RefusesHeaders(MemoryPublisher, bool);

impl Publisher for RefusesHeaders {
    type Payload = Take;
    type Error = MemoryError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&()>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, MemoryError, Take> {
        if msg.headers().iter().next().is_some() {
            return Err(MemoryError::ShutDown.into());
        }
        self.0.send(msg, options, by).await
    }

    fn carries_headers(&self, _destination: &str) -> bool {
        self.1
    }
}
