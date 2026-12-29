//! A test that hands the harness a state of its own is told what to write instead.
#![deny(deprecated)]

use std::convert::Infallible;
use std::error::Error;

use ruststream::memory::MemoryBroker;
use ruststream::runtime::{App, AppInfo, RustStream};
use ruststream::testing::{TestApp, TestBrokers};

struct Limits;

fn app() -> impl App<State = Limits> {
    RustStream::new(AppInfo::new("tank", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Limits))
        .with_broker(MemoryBroker::new(), |b| b)
}

fn own_limits(_brokers: &TestBrokers<'_>) -> Limits {
    Limits
}

async fn a_service_test() -> Result<(), Box<dyn Error>> {
    let tb = TestApp::with_state(app(), own_limits).await?;
    tb.shutdown().await?;
    Ok(())
}

fn main() {
    let _ = a_service_test;
}
