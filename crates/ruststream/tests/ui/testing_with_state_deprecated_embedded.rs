//! The embedded harness answers as the tokio one does; the builder's `with_state` is no part of
//! the deprecation.
#![deny(deprecated)]

use std::error::Error;

use ruststream::memory::local::LocalMemoryBroker;
use ruststream::runtime::{EmbeddedApp, Mounts};
use ruststream::testing::embedded::{TestApp, TestBrokers};

type Bus = LocalMemoryBroker<4>;

struct Limits;

fn app() -> EmbeddedApp<impl Mounts<State = Limits>> {
    EmbeddedApp::new()
        .with_state(Limits)
        .with_broker(Bus::new(), |b| b)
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
