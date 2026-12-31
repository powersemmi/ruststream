//! The compio harness answers as the tokio one does.
#![deny(deprecated)]

use std::convert::Infallible;
use std::error::Error;

use ruststream::memory::local::LocalMemoryBroker;
use ruststream::runtime::compio::{App, AppInfo, RustStream};
use ruststream::testing::compio::{TestApp, TestBrokers};

struct Limits;

fn app() -> impl App<State = Limits> {
    RustStream::new(AppInfo::new("tank", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Limits))
        .with_broker(LocalMemoryBroker::<4>::new(), |b| b)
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
