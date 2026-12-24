//! A device service that answers questions and one that asks, for both variants of the embedded
//! build: the including test hands the apps their bus.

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

/// Where a question wants its answer, as the headers a requester sends.
#[derive(Serialize)]
struct Address {
    #[serde(rename = "reply-to")]
    reply_to: &'static str,
    #[serde(rename = "correlation-id")]
    correlation_id: &'static str,
}

/// A question with its address.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "levels.ask", headers = Address, response = Level)]
struct AddressedAsk {
    tank: u8,
}

/// The same question as a handler asks it.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "levels.ask", response = Level)]
struct Ask {
    tank: u8,
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Level {
    percent: u8,
}

/// The answers a requester would wait for.
#[derive(Deserialize)]
struct Answered {
    #[serde(rename = "correlation-id")]
    correlation_id: u8,
}

#[subscriber(LocalMemorySource::new("levels.ask"), reply("levels.unrouted"))]
async fn on_ask(ask: &Ask) -> Level {
    Level {
        percent: ask.tank * 10,
    }
}

/// The inbox: it takes an answer that is the right one, under the id of its question.
#[subscriber(LocalMemorySource::new("inbox.7"))]
async fn on_answer(level: &Level, Contract(answered): Contract<Answered>) -> HandlerOutcome {
    if level.percent == 40 && answered.correlation_id == 42 {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

#[ruststream::app(runtime = embassy)]
fn answering(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_ask)
            .out_reply(LocalMemoryPublish)
            .transform(ToRequester)
            .include(on_answer)
    })
}

/// `ToRequester` sends the reply to the address the question names, under the question's id.
pub(crate) async fn an_answer_goes_to_its_address(bus: Bus) -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(answering(bus)).await?;
    let address = Address {
        reply_to: "inbox.7",
        correlation_id: "42",
    };
    tb.broker::<Bus>()
        .message(&AddressedAsk { tank: 4 })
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

/// The policy of a link that answers every question itself: the local bus brings no answers back.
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

/// The answer of the link: the first byte of the question, back.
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
        // A question without a tank gets no answer.
        let answer = msg.payload().first().map(|tank| Echoed {
            payload: [*tank],
            headers: Headers::new(),
        });
        ready(Ok(Echo(answer)))
    }
}

/// The answer in the link's own format.
#[derive(Deserialized)]
#[wire(decode = Gauge::read)]
struct Gauge(u8);

impl Gauge {
    fn read(payload: &[u8]) -> Result<Self, TryFromSliceError> {
        <[u8; 1]>::try_from(payload).map(|[level]| Self(level))
    }
}

/// A question in the link's own format: the tank, if any.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "gauges.ask", response = Gauge)]
struct AskGauge(&'static [u8]);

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
#[publishes(AskGauge, Reading)]
struct Gauges;

#[subscriber(LocalMemorySource::new("checks"))]
async fn on_check(check: &Check, Out(gauges): Out<impl Requester, Gauges>) -> HandlerOutcome {
    let ask = AskGauge(if check.known { b"4" } else { b"" });
    let level = match gauges.message(&ask).request().response().await {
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
fn asking(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_check).out(Gauges, LinkRequest))
}

/// A handler asks through its slot and reads the answer, or learns that none came.
pub(crate) async fn a_handler_asks_through_its_slot(bus: Bus) -> Result<(), Box<dyn Error>> {
    let tb = TestApp::start(asking(bus)).await?;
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
        "the tank with a gauge answers, and the other question times out",
    );
    tb.shutdown().await?;
    Ok(())
}

/// A question in the link's own format whose answer the codec of the mount site reads.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "tanks.ask", response = Volume)]
struct AskVolume(&'static [u8]);

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "tanks.read")]
#[serde(transparent)]
struct Volume {
    litres: u8,
}

#[derive(OutSlot)]
#[publishes(AskVolume, Volume)]
struct Tanks;

#[subscriber(LocalMemorySource::new("checks"))]
async fn on_volume_check(_check: &Check, Out(tanks): Out<impl Requester, Tanks>) -> HandlerOutcome {
    let ask = AskVolume(b"4");
    let Ok(volume) = tanks.message(&ask).request().response().await else {
        return HandlerOutcome::drop();
    };
    match tanks.message(&volume).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

/// The mount site reads the answers with `codec`, which makes forty litres of the link's `4`; the
/// reading leaves in the codec of the slot.
pub(crate) async fn the_mount_reads_the_answers_with(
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
