//! [`redelivery_address`] over publishers whose envelope has no headers, and against doubles that
//! say the wrong thing about their envelope.

use ruststream::memory::{MemoryBroker, MemoryError, MemoryPublisher, MemorySource};
use ruststream_core::{
    Bare, BytesMut, FromFramework, HeaderMap, OutgoingMessage, PublishOutcome, Publisher, Take,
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
