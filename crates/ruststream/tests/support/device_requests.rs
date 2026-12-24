//! A device service that responds to requests and one that sends them, for both variants of the
//! embedded build: the including test hands the apps their bus.

use std::array::TryFromSliceError;
use std::error::Error;
use std::future::ready;
use std::time::Duration;

use ruststream::codec::ActiveCodec;
use ruststream::memory::local::{
    ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryPublish, LocalMemoryPublisher,
    LocalMemorySource,
};
use ruststream::runtime::Headers as Contract;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Out, RequestError, ToRequester};
use ruststream::testing::embedded::TestApp;
use ruststream::{
    AckError, Deserialized, FromFramework, Headers, IncomingMessage, NoResponse, OutSlot, Outgoing,
    OutgoingFor, PairError, PendingResponse, PublishOutcome, PublishPolicy, Publisher, Requester,
    Serialized, Settle, subscriber,
};
use serde::{Deserialize, Serialize};

/// The board's bus: each subscription holds four messages.
pub(crate) type Bus = LocalMemoryBroker<4>;

/// Where a request wants its response, as the headers a requester sends.
#[derive(Serialize)]
struct Address {
    #[serde(rename = "reply-to")]
    reply_to: &'static str,
    #[serde(rename = "correlation-id")]
    correlation_id: &'static str,
}

/// A request with its address.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "levels.request", headers = Address, response = Level)]
struct AddressedRequest {
    tank: u8,
}

/// The same request without its address, as the responding handler reads it.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "levels.request", response = Level)]
struct LevelRequest {
    tank: u8,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Level {
    percent: u8,
}

/// The responses a requester would wait for.
#[derive(Deserialize)]
struct Correlated {
    #[serde(rename = "correlation-id")]
    correlation_id: u8,
}

#[subscriber(LocalMemorySource::new("levels.request"), reply("levels.unrouted"))]
async fn on_request(request: &LevelRequest) -> Level {
    Level {
        percent: request.tank * 10,
    }
}

/// The inbox: it takes a response that is the right one, under the id of its request.
#[subscriber(LocalMemorySource::new("inbox.7"))]
async fn on_response(level: &Level, Contract(matched): Contract<Correlated>) -> HandlerOutcome {
    if level.percent == 40 && matched.correlation_id == 42 {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[ruststream::app(runtime = embassy)]
fn responding(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_request)
            .out_reply(LocalMemoryPublish)
            .transform(ToRequester)
            .include(on_response)
    })
}

/// `ToRequester` sends the reply to the address the request names, under the request's id.
pub(crate) async fn a_response_goes_to_its_address(bus: Bus) -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(responding(bus)).await?;
    let address = Address {
        reply_to: "inbox.7",
        correlation_id: "42",
    };
    tb.broker::<Bus>()
        .message(&AddressedRequest { tank: 4 })
        .with_headers(&address)
        .publish()
        .await?;
    tb.broker::<Bus>()
        .subscriber("inbox.7")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await?;
    Ok(())
}

/// The policy of a link that responds to every request itself: the local bus brings no responses
/// back.
#[derive(Clone, Copy)]
struct LinkRequest;

impl PublishPolicy<ConnectedLocalMemoryBroker<4>> for LinkRequest {
    type Live = Link;

    fn pair(
        self,
        connected: &ConnectedLocalMemoryBroker<4>,
    ) -> impl Future<Output = Result<Link, PairError>> {
        ready(Ok(Link(connected.publisher())))
    }
}

#[derive(Clone)]
struct Link(LocalMemoryPublisher<4>);

impl Publisher for Link {
    type Payload = <LocalMemoryPublisher<4> as Publisher>::Payload;
    type Error = <LocalMemoryPublisher<4> as Publisher>::Error;
    type Options = <LocalMemoryPublisher<4> as Publisher>::Options;

    fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, Self::Error, Self::Payload>> {
        self.0.send(msg, options, by)
    }
}

/// The response of the link: the first byte of the request, back.
struct Echoed {
    payload: [u8; 1],
    headers: Headers,
}

impl IncomingMessage for Echoed {
    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn headers(&self) -> &Headers {
        &self.headers
    }
}

impl Settle for Echoed {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        ready(Err(AckError::Unsupported))
    }

    fn nack(self, _requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        ready(Err(AckError::Unsupported))
    }
}

struct Echo(Option<Echoed>);

impl PendingResponse for Echo {
    type Response = Echoed;
    type Error = <Link as Publisher>::Error;

    fn wait(self) -> impl Future<Output = Result<Echoed, NoResponse<Self::Error>>> {
        ready(self.0.ok_or(NoResponse::TimedOut))
    }

    fn time_left(&self) -> Duration {
        Duration::ZERO
    }
}

impl Requester for Link {
    type Pending = Echo;

    fn send_request(
        &self,
        msg: OutgoingFor<'_, Self::Payload>,
        _options: Option<&Self::Options>,
        _timeout: Option<Duration>,
        _by: FromFramework,
    ) -> impl Future<Output = Result<Echo, Self::Error>> {
        // A request without a tank gets no response.
        let response = msg.payload().first().map(|tank| Echoed {
            payload: [*tank],
            headers: Headers::new(),
        });
        ready(Ok(Echo(response)))
    }
}

/// The response in the link's own format.
#[derive(Deserialized)]
#[wire(decode = Gauge::read)]
struct Gauge(u8);

impl Gauge {
    fn read(payload: &[u8]) -> Result<Self, TryFromSliceError> {
        <[u8; 1]>::try_from(payload).map(|[level]| Self(level))
    }
}

/// A request in the link's own format: the tank, if any.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "gauges.request", response = Gauge)]
struct GaugeRequest(&'static [u8]);

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "checks")]
struct Check {
    known: bool,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "gauges.read")]
struct Reading {
    level: Option<u8>,
}

#[derive(OutSlot)]
#[publishes(GaugeRequest, Reading)]
struct Gauges;

#[subscriber(LocalMemorySource::new("checks"))]
async fn on_check(check: &Check, Out(gauges): Out<impl Requester, Gauges>) -> HandlerOutcome {
    let request = GaugeRequest(if check.known { b"4" } else { b"" });
    let level = match gauges.message(&request).request().response().await {
        Ok(Gauge(level)) => Some(level),
        Err(RequestError::TimedOut) => None,
        Err(_) => return HandlerOutcome::drop(),
    };
    match gauges.message(&Reading { level }).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

#[ruststream::app(runtime = embassy)]
fn requesting(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_check).out(Gauges, LinkRequest))
}

/// A handler sends a request through its slot and reads the response, or learns that none came.
pub(crate) async fn a_handler_sends_a_request_through_its_slot(
    bus: Bus,
) -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(requesting(bus)).await?;
    for known in [true, false] {
        tb.broker::<Bus>()
            .message(&Check { known })
            .publish()
            .await?;
    }
    assert_eq!(
        tb.broker::<Bus>()
            .published::<Reading>("gauges.read")
            .decoded(),
        [Reading { level: Some(b'4') }, Reading { level: None }],
        "the tank with a gauge responds, and the other request times out",
    );
    tb.shutdown().await?;
    Ok(())
}

/// A request in the link's own format whose response the codec of the mount site reads.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "tanks.request", response = Volume)]
struct VolumeRequest(&'static [u8]);

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "tanks.read")]
#[serde(transparent)]
struct Volume {
    litres: u8,
}

#[derive(OutSlot)]
#[publishes(VolumeRequest, Volume)]
struct Tanks;

#[subscriber(LocalMemorySource::new("checks"))]
async fn on_volume_check(check: &Check, Out(tanks): Out<impl Requester, Tanks>) -> HandlerOutcome {
    let request = VolumeRequest(if check.known { b"4" } else { b"x" });
    let volume = match tanks.message(&request).request().response().await {
        Ok(volume) => volume,
        Err(RequestError::Decode(_)) => return HandlerOutcome::drop(),
        Err(_) => return HandlerOutcome::retry(),
    };
    match tanks.message(&volume).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// The mount site reads the responses with `codec`, which makes forty litres of the link's `4` and
/// refuses its `x`; the reading leaves in the codec of the slot.
pub(crate) async fn the_mount_reads_the_responses_with(
    bus: Bus,
    codec: impl ActiveCodec + 'static,
) -> Result<(), Box<dyn Error>> {
    let app = EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_volume_check)
            .out(Tanks, LinkRequest)
            .response_codec(codec)
    });
    let tb = TestApp::start(app).await?;
    tb.broker::<Bus>()
        .message(&Check { known: true })
        .publish()
        .await?;
    tb.broker::<Bus>()
        .subscriber("checks")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<Bus>()
        .message(&Check { known: false })
        .publish()
        .await?;
    tb.broker::<Bus>()
        .subscriber("checks")
        .assert_called(2)
        .settled(HandlerOutcome::drop());
    assert_eq!(
        tb.broker::<Bus>()
            .published::<Volume>("tanks.read")
            .decoded(),
        [Volume { litres: 40 }],
        "the codec of the mount site counts tens",
    );
    tb.shutdown().await?;
    Ok(())
}
