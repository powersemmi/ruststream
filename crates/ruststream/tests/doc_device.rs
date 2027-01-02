//! The device service the embedded runtime pages teach, built without `alloc`: a handler on the
//! board's bus, a reply, a retry, a continuation and a batch, each in the form the build holds.
//! The regions are the excerpts of those pages.

// The app and its handlers are not `Send`: the harness polls them inside the test's future.
#![allow(clippy::future_not_send)]
#![cfg(not(ruststream_alloc))]

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use assert_no_alloc::AllocDisabler;
use embassy_executor::{Executor, Spawner};
use embassy_time::Timer;
use futures::executor::block_on;
use ruststream::memory::local::{
    LocalMemoryBroker, LocalMemoryBus, LocalMemoryPublish, LocalMemorySource,
};
use ruststream::runtime::{
    EmbeddedApp, Failures, HandlerOutcome, Health, MountSteps, Mounts, Out, Outcomes,
    SubscriberSettings,
};
use ruststream::testing::embedded::TestApp;
use ruststream::{Deserialized, Headers, OutSlot, Outgoing, Publisher, Serialized, subscriber};
use serde::{Deserialize, Serialize};

#[path = "support/embedded_batch.rs"]
mod embedded_batch;

use embedded_batch::on_big_stack;

// --8<-- [start:bus]
/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// The bus is a `static` the board declares; the app function receives a broker built over it,
/// `Bus::new(&BUS)`.
static BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
// --8<-- [end:bus]

// --8<-- [start:service]

// --8<-- [start:messages]
/// A sensor's reading, as the other end of the bus encodes it with postcard, the build's default codec.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "sensors/temp")]
struct Reading {
    sensor: u8,
    millivolts: u16,
}

/// What the board reports for a reading.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "reports")]
struct Report {
    sensor: u8,
    celsius: i16,
}
// --8<-- [end:messages]

// --8<-- [start:reading-handler]
/// Reports every reading in degrees.
#[subscriber(LocalMemorySource::new("sensors/temp"), reply)]
async fn on_reading(reading: &Reading) -> Report {
    let millivolts = i32::from(reading.millivolts);
    Report {
        sensor: reading.sensor,
        celsius: i16::try_from((millivolts - 500) / 10).unwrap_or(i16::MAX),
    }
}
// --8<-- [end:reading-handler]

/// Takes the reports and updates the display once each is acknowledged.
#[subscriber(LocalMemorySource::new("reports"))]
async fn on_report(report: &Report) -> HandlerOutcome {
    let celsius = report.celsius;
    // The continuation lives in a room of 128 bytes; a capture past it does not compile.
    HandlerOutcome::ack().and_after(async move { show(celsius).await })
}

/// Draws a temperature on the board's display.
async fn show(celsius: i16) {
    Timer::after_millis(10).await;
    let _ = celsius;
}

// --8<-- [start:mount]
fn app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_report)
            .include(on_reading)
            .out_reply(LocalMemoryPublish)
            .encode_capacity::<64>()
    })
}
// --8<-- [end:mount]
// --8<-- [end:service]

/// The retries that found no room to wait, in a counter of the board's.
static LOST: AtomicUsize = AtomicUsize::new(0);

/// The state of the app: the counter a handler reaches.
#[derive(Clone, Copy)]
struct Lost(&'static AtomicUsize);

// --8<-- [start:allocator]
/// Fails an allocation made while the harness polls the app.
#[global_allocator]
static ALLOCATOR: AllocDisabler = AllocDisabler;
// --8<-- [end:allocator]

// --8<-- [start:reply-mount]
fn reply_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_reading)
            .out_reply(LocalMemoryPublish)
            .encode_capacity::<64>()
    })
}
// --8<-- [end:reply-mount]

// --8<-- [start:alarm]
/// The alert the board raises for a sensor.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "alerts")]
struct Alert {
    sensor: u8,
}

/// The slot alerts leave through.
#[derive(OutSlot)]
#[publishes(Alert)]
struct Alarms;

/// Raises an alert for a report past fifty degrees.
#[subscriber(LocalMemorySource::new("reports"))]
async fn on_hot(report: &Report, Out(alarms): Out<impl Publisher, Alarms>) -> HandlerOutcome {
    if report.celsius <= 50 {
        return HandlerOutcome::ack();
    }
    let alert = Alert {
        sensor: report.sensor,
    };
    match alarms.message(&alert).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}
// --8<-- [end:alarm]

// --8<-- [start:alarm-mount]
fn device_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_reading)
            .out_reply(LocalMemoryPublish)
            .encode_capacity::<64>()
            .include(on_hot)
            .out(Alarms, LocalMemoryPublish)
    })
}
// --8<-- [end:alarm-mount]

// --8<-- [start:retry]
/// A humidity reading.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "sensors/humidity")]
struct Humidity {
    sensor: u8,
    percent: u8,
}

/// Asks for the reading again in a minute, and counts a retry that found no room to wait.
#[subscriber(LocalMemorySource::new("sensors/humidity"))]
async fn on_humidity(reading: &Humidity, ctx: &mut Context<'_, (), Lost>) -> HandlerOutcome {
    let lost = ctx.state().0;
    let _ = reading.sensor;
    HandlerOutcome::retry_after(Duration::from_secs(60)).error(async move |failures: &Failures| {
        lost.fetch_add(failures.len(), Ordering::Relaxed);
    })
}

// --8<-- [start:retry-mount]
fn retrying_app(bus: Bus) -> EmbeddedApp<impl Mounts<State = Lost>> {
    EmbeddedApp::new()
        .with_state(Lost(&LOST))
        .with_broker(bus, |b| {
            // Room for two delayed retries at a time.
            b.include(on_humidity).retry_capacity::<2>()
        })
}
// --8<-- [end:retry-mount]
// --8<-- [end:retry]

// --8<-- [start:batch]
/// A frame from the sensor, as its bytes.
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

/// Takes the frames that arrived together, up to eight.
#[subscriber(LocalMemorySource::new("sensors/burst"))]
async fn on_burst(frames: &[Frame<'_>]) -> HandlerOutcome {
    let bytes: usize = frames.iter().map(|frame| frame.0.len()).sum();
    let _ = bytes;
    HandlerOutcome::ack()
}

fn batching_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_burst.batch::<8>()))
}
// --8<-- [end:batch]

// --8<-- [start:batch-each]
/// Settles each frame on its own: an empty frame is dropped, the others are acknowledged.
#[subscriber(LocalMemorySource::new("sensors/frames"))]
async fn on_frames(frames: &[Frame<'_>]) -> Outcomes<HandlerOutcome, 4> {
    let mut outcomes = Outcomes::new();
    for frame in frames {
        let outcome = if frame.0.is_empty() {
            HandlerOutcome::drop()
        } else {
            HandlerOutcome::ack()
        };
        // The mount takes at most four frames, so every outcome has its place.
        let _ = outcomes.push(outcome);
    }
    outcomes
}

fn framing_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| b.include(on_frames.batch::<4>()))
}
// --8<-- [end:batch-each]

// --8<-- [start:batch-retry]
/// A reading that may be a spike.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "sensors/spikes")]
struct Spike {
    sensor: u8,
    millivolts: u16,
}

/// Asks for the whole burst again in a minute when the display is busy.
#[subscriber(LocalMemorySource::new("sensors/spikes"))]
async fn on_spikes(readings: &[Spike]) -> Outcomes<HandlerOutcome, 4> {
    readings
        .iter()
        .map(|reading| {
            if reading.millivolts > 3000 {
                HandlerOutcome::retry_after(Duration::from_secs(60))
            } else {
                HandlerOutcome::ack()
            }
        })
        .collect()
}

fn spiking_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        // Room for the four delayed copies a full batch can ask for.
        b.include(on_spikes.batch::<4>()).retry_capacity::<4>()
    })
}
// --8<-- [end:batch-retry]

// --8<-- [start:batch-reply]
/// A reading of the burst.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "sensors/batch")]
struct Sample {
    sensor: u8,
    millivolts: u16,
}

/// Reports every reading of the batch, one report for each.
#[subscriber(LocalMemorySource::new("sensors/batch"), reply)]
async fn on_readings(readings: &[Sample]) -> Outcomes<Report, 4> {
    readings
        .iter()
        .map(|reading| Report {
            sensor: reading.sensor,
            celsius: i16::try_from((i32::from(reading.millivolts) - 500) / 10).unwrap_or(i16::MAX),
        })
        .collect()
}

fn reporting_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_report)
            .include(on_readings.batch::<4>())
            .out_reply(LocalMemoryPublish)
    })
}
// --8<-- [end:batch-reply]

/// A reading that takes the handler a second.
#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "sensors/slow")]
struct Slow {
    sensor: u8,
}

/// Waits a second on the board's clock, as a slow sensor does.
#[subscriber(LocalMemorySource::new("sensors/slow"))]
async fn on_slow(reading: &Slow) -> HandlerOutcome {
    let _ = reading.sensor;
    Timer::after_secs(1).await;
    HandlerOutcome::ack()
}

// --8<-- [start:pool]
fn pooled_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        // Up to four readings in hand at once.
        b.include(on_slow).pool::<4>()
    })
}
// --8<-- [end:pool]

// --8<-- [start:keyed]
fn keyed_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        // Four workers, a delivery's worker chosen by its partition key.
        b.include(on_slow).keyed::<4>()
    })
}
// --8<-- [end:keyed]

// --8<-- [start:refusal]
fn refusing_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        // Four readings at once, and two places for the reports the bus refuses.
        b.include(on_reading)
            .out_reply(LocalMemoryPublish)
            .pool::<4>()
            .refusal_capacity::<2>()
    })
}
// --8<-- [end:refusal]

// --8<-- [start:fixed-forms]
/// Counts the alerts that left the board.
static SENT: AtomicUsize = AtomicUsize::new(0);

/// Publishes an alert with its unit in the headers, and counts it once the report is acknowledged.
#[subscriber(LocalMemorySource::new("reports"))]
async fn on_tagged(
    report: &Report,
    ctx: &mut Context<'_>,
    Out(alarms): Out<impl Publisher, Alarms>,
) -> HandlerOutcome {
    // The delivery holds four registrations: a refused one is not run.
    let counted = ctx.after_ack(async move {
        SENT.fetch_add(1, Ordering::Relaxed);
    });
    if counted.is_err() {
        return HandlerOutcome::retry();
    }
    // Without `alloc`, `Headers` is a `FixedHeaders` map, and a header that does not fit is refused.
    let mut headers = Headers::new();
    if headers.insert("unit", "celsius").is_err() {
        return HandlerOutcome::drop();
    }
    let alert = Alert {
        sensor: report.sensor,
    };
    match alarms.message(&alert).with_headers(headers).publish().await {
        Ok(()) => HandlerOutcome::ack(),
        Err(_) => HandlerOutcome::retry(),
    }
}

fn tagged_app(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(bus, |b| {
        b.include(on_tagged).out(Alarms, LocalMemoryPublish)
    })
}
// --8<-- [end:fixed-forms]

/// The order of the stop, one digit a step.
static TRAIL: AtomicUsize = AtomicUsize::new(0);

/// Adds a step to the trail.
fn mark(step: usize) {
    let seen = TRAIL.load(Ordering::Relaxed);
    TRAIL.store(seen * 10 + step, Ordering::Relaxed);
}

/// The board's display, dimmed before the stop.
fn dim_display() {
    mark(1);
}

/// The board's radio, switched off once the brokers are gone.
fn radio_off() {
    mark(2);
}

/// The board's power switch.
fn cut_power() {
    mark(3);
}

// --8<-- [start:running]
#[ruststream::app(runtime = embassy)]
fn board(bus: Bus) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new()
        .with_broker(bus, |b| b.include(on_report))
        .on_shutdown(async |(): &()| {
            // The brokers are still connected.
            dim_display();
            Ok::<(), fmt::Error>(())
        })
        .after_shutdown(async |(): &()| {
            // The brokers are shut down.
            radio_off();
            Ok::<(), fmt::Error>(())
        })
}

/// The board's `main` spawns the app's task and its own.
fn start(spawner: Spawner, bus: Bus) {
    spawner.spawn(board::task(bus).expect("the app task is free"));
    spawner.spawn(power().expect("the power task is free"));
}

/// A button asks the app to stop.
fn on_button() {
    board::CONTROL.stop();
}

/// Waits for the app to end, then cuts the power.
#[embassy_executor::task]
async fn power() {
    let mut seen = board::CONTROL.health();
    while !matches!(seen, Health::Stopped | Health::Failed) {
        seen = board::CONTROL.changed(seen).await;
    }
    cut_power();
}
// --8<-- [end:running]

/// The scenario of the pool and of the keyed workers: two readings arrive, and one second later
/// both are handled, so both were in hand at once.
fn two_at_once<M: Mounts + 'static>(
    app: impl FnOnce(Bus) -> EmbeddedApp<M> + Send + 'static,
    bus: &'static LocalMemoryBus<4>,
) -> Result<(), Box<dyn Error>> {
    on_big_stack(async move || {
        let tb = TestApp::start(app(Bus::new(bus))).await?;
        let reading = Slow { sensor: 1 };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.advance(Duration::from_secs(1)).await?;
        tb.broker::<Bus>()
            .subscriber("sensors/slow")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_pool_handles_deliveries_at_once() -> Result<(), Box<dyn Error>> {
    static POOL_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
    two_at_once(pooled_app, &POOL_BUS)
}

#[test]
fn keyed_workers_share_deliveries_without_a_key() -> Result<(), Box<dyn Error>> {
    static KEYED_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
    two_at_once(keyed_app, &KEYED_BUS)
}

#[test]
fn a_mount_with_places_for_refusals_replies() -> Result<(), Box<dyn Error>> {
    static PLACES_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
    on_big_stack(async || {
        let tb = TestApp::start(refusing_app(Bus::new(&PLACES_BUS))).await?;
        let reading = Reading {
            sensor: 1,
            millivolts: 700,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>()
            .published::<Report>("reports")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_device_publishes_headers_and_registers_work() -> Result<(), Box<dyn Error>> {
    static FIXED_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
    on_big_stack(async || {
        let tb = TestApp::start(tagged_app(Bus::new(&FIXED_BUS))).await?;
        let report = Report {
            sensor: 3,
            celsius: 70,
        };
        tb.broker::<Bus>().message(&report).publish().await?;
        tb.settle().await?;
        tb.out::<Alarms>()
            .assert_called_once()
            .with_header("unit", "celsius");
        assert_eq!(SENT.load(Ordering::Relaxed), 1);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_stop_runs_the_hooks_before_the_app_is_stopped() {
    static RUNNING_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
    static DONE: AtomicBool = AtomicBool::new(false);

    #[embassy_executor::task]
    async fn drive(spawner: Spawner) {
        start(spawner, Bus::new(&RUNNING_BUS));
        yield_often().await;
        assert_eq!(board::CONTROL.health(), Health::Running);
        on_button();
        yield_often().await;
        DONE.store(true, Ordering::Relaxed);
    }

    /// Lets the other tasks of the executor run.
    async fn yield_often() {
        for _ in 0..8 {
            embassy_futures::yield_now().await;
        }
    }

    thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let executor = Box::leak(Box::new(Executor::new()));
            executor.run_until(
                |spawner: Spawner| spawner.spawn(drive(spawner).expect("the driver task is free")),
                || DONE.load(Ordering::Relaxed),
            );
        })
        .expect("the thread spawns")
        .join()
        .expect("the executor finishes");

    assert_eq!(board::CONTROL.health(), Health::Stopped);
    // `on_shutdown`, then `after_shutdown`, then the task that waits for the stop.
    assert_eq!(TRAIL.load(Ordering::Relaxed), 123);
}

/// A frame the test publishes to the per-frame subscription.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "sensors/frames")]
struct Framed(&'static [u8]);

#[test]
fn a_batch_settles_each_frame() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(framing_app(Bus::new(&FRAMES_BUS))).await?;
        tb.broker::<Bus>().message(&Framed(b"")).publish().await?;
        tb.settle().await?;
        tb.broker::<Bus>()
            .subscriber("sensors/frames")
            .settled(HandlerOutcome::drop());
        tb.broker::<Bus>().message(&Framed(b"ok")).publish().await?;
        tb.settle().await?;
        tb.broker::<Bus>()
            .subscriber("sensors/frames")
            .assert_called(2)
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    })
}

/// The bus of the per-frame scenario.
static FRAMES_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// A frame the test publishes to the burst subscription.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "sensors/burst")]
struct Burst(&'static [u8]);

#[test]
fn a_reading_is_reported() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(app(Bus::new(&BUS))).await?;
        let reading = Reading {
            sensor: 1,
            millivolts: 700,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>()
            .subscriber("reports")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}

// --8<-- [start:device-test]
#[test]
fn a_hot_reading_raises_an_alert() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(device_app(Bus::new(&BUS))).await?;
        let reading = Reading {
            sensor: 2,
            millivolts: 1200,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>()
            .subscriber("reports")
            .assert_called_once();
        tb.out::<Alarms>()
            .assert_called_once()
            .decoded_as::<Alert>()
            .with(&Alert { sensor: 2 });
        tb.shutdown().await?;
        Ok(())
    })
}
// --8<-- [end:device-test]

/// The bus of the reply scenario.
static REPLY_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_reading_is_answered_with_a_report() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(reply_app(Bus::new(&REPLY_BUS))).await?;
        let reading = Reading {
            sensor: 1,
            millivolts: 700,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>()
            .subscriber("sensors/temp")
            .assert_called_once();
        tb.broker::<Bus>()
            .published::<Report>("reports")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}

/// The bus of the mild scenario.
static MILD_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_mild_reading_raises_no_alert() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(device_app(Bus::new(&MILD_BUS))).await?;
        let reading = Reading {
            sensor: 1,
            millivolts: 700,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>()
            .subscriber("reports")
            .assert_called_once();
        tb.out::<Alarms>().assert_not_called();
        tb.shutdown().await?;
        Ok(())
    })
}

// --8<-- [start:test]
#[test]
fn a_retry_waits_for_its_delay() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(retrying_app(Bus::new(&BUS))).await?;
        let reading = Humidity {
            sensor: 1,
            percent: 40,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.advance(Duration::from_secs(60)).await?;
        tb.broker::<Bus>()
            .subscriber("sensors/humidity")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    })
}
// --8<-- [end:test]

#[test]
fn a_burst_arrives_as_a_batch() -> Result<(), Box<dyn Error>> {
    block_on(async {
        let tb = TestApp::start(batching_app(Bus::new(&BUS))).await?;
        tb.broker::<Bus>().message(&Burst(b"21")).publish().await?;
        tb.broker::<Bus>()
            .subscriber("sensors/burst")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}

/// The bus of the batch retry scenario.
static SPIKES_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

/// The bus of the batch reply scenario.
static BATCH_BUS: LocalMemoryBus<4> = LocalMemoryBus::new();

#[test]
fn a_batch_retries_its_elements() -> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(spiking_app(Bus::new(&SPIKES_BUS))).await?;
        let spike = Spike {
            sensor: 1,
            millivolts: 3300,
        };
        tb.broker::<Bus>().message(&spike).publish().await?;
        tb.advance(Duration::from_secs(60)).await?;
        tb.broker::<Bus>()
            .subscriber("sensors/spikes")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_batch_replies_to_each_reading() -> Result<(), Box<dyn Error>> {
    on_big_stack(async || {
        let tb = TestApp::start(reporting_app(Bus::new(&BATCH_BUS))).await?;
        let reading = Sample {
            sensor: 1,
            millivolts: 700,
        };
        tb.broker::<Bus>().message(&reading).publish().await?;
        tb.broker::<Bus>()
            .subscriber("reports")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    })
}
