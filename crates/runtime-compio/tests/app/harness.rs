//! How the compio `TestApp` starts an app in process: with the dependencies the test gives the app
//! function, and the refusals it makes before and while the brokers connect.

use std::error::Error;
use std::future::ready;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use compio::runtime::Runtime;
use ruststream::memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
use ruststream::runtime::compio::{App, AppInfo, RustStream};
use ruststream::runtime::{HandlerOutcome, PublishExt};
use ruststream::testing::compio::TestApp;
use ruststream::{Broker, Deserialized, Outgoing, Serialized, subscriber};

/// A broker no crate gave an in-process mode.
struct Remote;

impl Broker for Remote {
    type Error = io::Error;
    type Connected = <LocalMemoryBroker<8> as Broker>::Connected;

    fn connect(self) -> impl Future<Output = Result<Self::Connected, Self::Error>> {
        ready(Err(io::Error::other("no server in a test")))
    }
}

/// A reading the test sends through the publisher it paired from the app's broker.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "readings")]
struct Reading(&'static [u8]);

/// A reading, as its bytes.
#[derive(Deserialized)]
struct Level<'a>(&'a [u8]);

/// What the handlers and hooks read: the level from which a reading is an alarm.
struct Limits {
    alarm: u8,
}

#[subscriber(LocalMemorySource::new("readings"))]
async fn watch(level: &Level<'_>, ctx: &mut Context<'_, (), Limits>) -> HandlerOutcome {
    if level.0.first().copied().unwrap_or(0) < ctx.state().alarm {
        HandlerOutcome::ack()
    } else {
        HandlerOutcome::drop()
    }
}

/// The service's app, with the limit its caller gives it.
fn app(alarm: u8, hooked: Arc<AtomicU32>) -> impl App {
    RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, io::Error>(Limits { alarm }))
        .after_startup(async move |limits: Arc<Limits>| {
            hooked.store(u32::from(limits.alarm), Ordering::SeqCst);
            Ok::<_, io::Error>(())
        })
        .with_broker(LocalMemoryBroker::<8>::new(), |b| b.include(watch))
}

#[test]
fn the_dependencies_a_test_gives_the_app_reach_its_handlers_and_hooks() -> Result<(), Box<dyn Error>>
{
    let hooked = Arc::new(AtomicU32::new(0));

    Runtime::new()?.block_on(async {
        let tb = TestApp::start(app(50, Arc::clone(&hooked))).await?;
        tb.broker::<LocalMemoryBroker<8>>()
            .message(&Reading(b"\x64"))
            .publish()
            .await?;
        tb.broker::<LocalMemoryBroker<8>>()
            .subscriber("readings")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok::<_, Box<dyn Error>>(())
    })?;

    assert_eq!(hooked.load(Ordering::SeqCst), 50);
    Ok(())
}

#[test]
fn a_token_bound_before_the_start_publishes_to_the_bus_the_assertions_read()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let bus = LocalMemoryBroker::<8>::new().bindable();
        let sensor = bus.bind(LocalMemoryPublish);
        let service = RustStream::new(AppInfo::new("svc", "0.1.0")).register_broker(bus);
        let tb = TestApp::start(service).await?;

        let sensor = sensor.live().await?;
        sensor.message(&Reading(b"21")).publish().await?;
        tb.settle().await?;

        tb.broker::<LocalMemoryBroker<8>>()
            .published::<()>("readings")
            .assert_called_once()
            .with_raw(b"21");
        tb.shutdown().await?;
        Ok(())
    })
}

#[test]
#[should_panic(expected = "the app has more than one broker of type")]
fn addressing_a_duplicated_broker_type_names_it() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker_labeled("a", LocalMemoryBroker::<8>::new(), |b| b)
        .with_broker_labeled("b", LocalMemoryBroker::<8>::new(), |b| b);

    Runtime::new().expect("a runtime").block_on(async {
        let tb = TestApp::start(app).await.expect("start");
        let _ = tb.broker::<LocalMemoryBroker<8>>();
    });
}

#[test]
fn a_broker_with_no_in_process_mode_is_refused_by_name() -> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).register_broker(Remote);

    let error = Runtime::new()?
        .block_on(TestApp::start(app))
        .expect_err("a test cannot reach a server");

    assert!(error.to_string().contains("Remote"), "{error}");
    Ok(())
}

#[test]
fn a_state_producer_that_fails_stops_the_harness_before_a_broker_connects()
-> Result<(), Box<dyn Error>> {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async |()| Err::<(), _>(io::Error::other("no database")))
        .register_broker(LocalMemoryBroker::<8>::new());

    let error = Runtime::new()?
        .block_on(TestApp::start(app))
        .expect_err("the producer failed");

    assert!(error.to_string().contains("no database"), "{error}");
    Ok(())
}
