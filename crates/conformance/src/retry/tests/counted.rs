//! [`counted`] over the in-memory broker, which counts its requeues and delayed redeliveries, and
//! over descriptors whose `Counted<..>` promises what the broker behind them does not do, the modes
//! that keep no count and delay a delivery themselves among them.

use std::{convert::Infallible, future::ready, time::Duration};

use futures::{Stream, StreamExt};
use tokio::time;

use crate::retry::{counted, redelivery_address};
use ruststream::memory::{
    ConnectedMemoryBroker, MemoryBroker, MemoryError, MemoryMessage, MemoryPublisher,
    MemorySubscriber,
};
use ruststream_core::{
    AckError, AddressedCopies, Bare, Counted, CountsDeliveries, FromFramework, HeaderMap,
    IncomingMessage, OutgoingMessage, Publisher, RedeliveryAddress, RedeliveryAddressed, Settle,
    Subscribe, Subscriber, SubscriptionSource,
};
use ruststream_runtime::RETRY_COUNT_HEADER;

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
async fn a_counted_subscription_passes() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::None),
        |connected| connected.publisher(),
    )
    .await;
}

/// The runtime publishes the delayed copy itself and writes the count on it.
#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
async fn an_uncounted_value_without_a_delay_of_its_own_passes() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::NoNativeDelay).uncounted_mode(),
        |connected| connected.publisher(),
    )
    .await;
}

/// The mode reports the count of the copy it reads, which a cap never looks at: the header counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncounted_value_whose_count_starts_over_passes_the_address_check() {
    redelivery_address(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::StartsOver).uncounted_mode(),
        ConnectedMemoryBroker::publisher,
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
async fn an_uncounted_value_whose_delay_advances_the_header_passes() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::AdvancesHeader).uncounted_mode(),
        |connected| connected.publisher(),
    )
    .await;
}

/// Neither a count nor a header grows, so a cap would never be reached.
#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "on the delivery after nack_after is None, expected Some(\"1\")")]
async fn an_uncounted_value_whose_delay_returns_the_message_unchanged_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::None).uncounted_mode(),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(
    expected = "on the delivery after a second nack_after is Some(\"1\"), expected Some(\"2\")"
)]
async fn an_uncounted_value_whose_header_stops_at_one_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::HeaderStops).uncounted_mode(),
        |connected| connected.publisher(),
    )
    .await;
}

/// A cap is refused on a subscription that reads the payload alone, so its delay holds nothing.
#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
async fn an_uncounted_value_that_reads_no_headers_is_not_checked() {
    counted(
        MemoryBroker::new,
        |name| PayloadAlone(Tally::new(name, Defect::None).uncounted_mode()),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "a descriptor that wraps another forwards the wrapped value's")]
async fn a_wrapper_that_does_not_forward_the_answer_fails() {
    counted(
        MemoryBroker::new,
        |name| Forgets(Tally::new(name, Defect::Stuck).uncounted_mode()),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "on the redelivery after nack(true) is Some(1), expected Some(2)")]
async fn a_count_that_stays_at_one_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::Stuck),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "on the redelivery after nack_after is Some(1), expected Some(3)")]
async fn a_count_that_starts_over_after_a_delay_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::RestartsOnDelay),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "on the first delivery is None, expected Some(1)")]
async fn a_broker_that_reports_no_count_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::Silent),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "supports_nack_after() must hold")]
async fn a_subscription_without_native_delay_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::NoNativeDelay),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "counted: nack(true) failed: Unsupported")]
async fn a_subscription_that_cannot_requeue_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::NoRequeue),
        |connected| connected.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(start_paused = true)]
#[should_panic(expected = "the redelivery after nack_after did not arrive")]
async fn a_delayed_retry_that_loses_the_message_fails() {
    counted(
        MemoryBroker::new,
        |name| Tally::new(name, Defect::DelayLoses),
        |connected| connected.publisher(),
    )
    .await;
}

/// How a [`Tally`]'s subscription breaks the promise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Defect {
    None,
    /// Every delivery is reported as the first.
    Stuck,
    /// A delayed retry comes back as a new message.
    RestartsOnDelay,
    /// No delivery reports a count.
    Silent,
    /// The subscription leaves the delay to the runtime.
    NoNativeDelay,
    /// Every delivery is reported as the first, and the delay is left to the runtime.
    StartsOver,
    /// An immediate requeue is unsupported.
    NoRequeue,
    /// A delayed retry answers `Ok` and the message never comes back.
    DelayLoses,
    /// A delayed retry comes back as a copy with the retry count advanced.
    AdvancesHeader,
    /// A delayed retry comes back as a copy whose retry count is `1` every time.
    HeaderStops,
}

/// A counted descriptor over the in-memory bus, broken on request.
#[derive(Debug, Clone)]
struct Tally {
    name: String,
    defect: Defect,
    uncounted: Option<&'static str>,
}

impl Tally {
    fn new(name: &str, defect: Defect) -> Self {
        Self {
            name: name.to_owned(),
            defect,
            uncounted: None,
        }
    }

    /// A value of the descriptor that says it keeps no count.
    fn uncounted_mode(mut self) -> Self {
        self.uncounted = Some("this mode hands a message out once");
        self
    }
}

impl SubscriptionSource<ConnectedMemoryBroker> for Tally {
    type Subscriber = TallySubscriber;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        &self.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<TallySubscriber, MemoryError> {
        Ok(TallySubscriber {
            inner: Subscribe::subscribe(connected, &self.name).await?,
            defect: self.defect,
            name: self.name,
            publisher: connected.publisher(),
        })
    }
}

impl CountsDeliveries<ConnectedMemoryBroker> for Tally {
    fn uncounted(&self) -> Option<&'static str> {
        self.uncounted
    }
}

impl RedeliveryAddressed<ConnectedMemoryBroker> for Tally {
    fn redelivery_address(
        &self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<RedeliveryAddress, MemoryError>> {
        ready(Ok(RedeliveryAddress::new(self.name.clone())))
    }
}

/// A wrapper that claims a count for every value of what it wraps.
#[derive(Debug, Clone)]
struct Forgets(Tally);

impl SubscriptionSource<ConnectedMemoryBroker> for Forgets {
    type Subscriber = TallySubscriber;
    type Copies = Counted<AddressedCopies>;

    fn name(&self) -> &str {
        &self.0.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<TallySubscriber, MemoryError> {
        self.0.subscribe(connected).await
    }
}

impl CountsDeliveries<ConnectedMemoryBroker> for Forgets {
    fn uncounted(&self) -> Option<&'static str> {
        None
    }
}

/// A descriptor whose deliveries are read as the payload alone.
#[derive(Debug, Clone)]
struct PayloadAlone(Tally);

impl SubscriptionSource<ConnectedMemoryBroker> for PayloadAlone {
    type Subscriber = TallySubscriber;
    type Copies = Counted<Bare<AddressedCopies>>;

    fn name(&self) -> &str {
        &self.0.name
    }

    async fn subscribe(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> Result<TallySubscriber, MemoryError> {
        self.0.subscribe(connected).await
    }
}

impl CountsDeliveries<ConnectedMemoryBroker> for PayloadAlone {
    fn uncounted(&self) -> Option<&'static str> {
        self.0.uncounted
    }
}

struct TallySubscriber {
    inner: MemorySubscriber,
    defect: Defect,
    name: String,
    publisher: MemoryPublisher,
}

impl Subscriber for TallySubscriber {
    type Message = TallyMessage;
    type Error = Infallible;

    fn stream(&mut self) -> impl Stream<Item = Result<TallyMessage, Infallible>> + Send + '_ {
        let defect = self.defect;
        let name = self.name.clone();
        let publisher = self.publisher.clone();
        self.inner.stream().map(move |item| {
            item.map(|inner| TallyMessage {
                inner,
                defect,
                name: name.clone(),
                publisher: publisher.clone(),
            })
        })
    }
}

struct TallyMessage {
    inner: MemoryMessage,
    defect: Defect,
    name: String,
    publisher: MemoryPublisher,
}

impl IncomingMessage for TallyMessage {
    fn payload(&self) -> &[u8] {
        self.inner.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.inner.headers()
    }

    fn redelivery_count(&self) -> Option<u64> {
        let count = self.inner.redelivery_count();
        match self.defect {
            Defect::Stuck | Defect::StartsOver => count.map(|_| 1),
            Defect::Silent => None,
            _ => count,
        }
    }
}

async fn publish_again(
    publisher: &MemoryPublisher,
    name: &str,
    payload: &[u8],
    headers: HeaderMap,
) -> Result<(), AckError> {
    publisher
        .send(
            OutgoingMessage::produced(name, payload.into()).with_headers(headers),
            None,
            FromFramework::__VALUE,
        )
        .await
        .map_err(|failed| AckError::Broker(Box::new(failed.into_error())))
}

impl Settle for TallyMessage {
    async fn ack(self) -> Result<(), AckError> {
        self.inner.ack().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        if self.defect == Defect::NoRequeue {
            return Err(AckError::Unsupported);
        }
        self.inner.nack(requeue).await
    }

    fn supports_nack_after(&self) -> bool {
        !matches!(self.defect, Defect::NoNativeDelay | Defect::StartsOver)
    }

    async fn nack_after(self, delay: Duration) -> Result<(), AckError> {
        match self.defect {
            Defect::DelayLoses => self.inner.ack().await,
            // The delay is served by publishing the payload again, so the bus counts from one.
            Defect::RestartsOnDelay => {
                let payload = self.inner.payload().to_vec();
                self.inner.ack().await?;
                time::sleep(delay).await;
                publish_again(&self.publisher, &self.name, &payload, HeaderMap::new()).await
            }
            Defect::AdvancesHeader | Defect::HeaderStops => {
                let carried = self.inner.headers().get_str(RETRY_COUNT_HEADER);
                let count = match self.defect {
                    Defect::HeaderStops => 1,
                    _ => carried.and_then(|count| count.parse().ok()).unwrap_or(0) + 1,
                };
                let mut headers = HeaderMap::new();
                headers.insert(RETRY_COUNT_HEADER, count.to_string());
                let payload = self.inner.payload().to_vec();
                self.inner.ack().await?;
                time::sleep(delay).await;
                publish_again(&self.publisher, &self.name, &payload, headers).await
            }
            _ => self.inner.nack_after(delay).await,
        }
    }
}
