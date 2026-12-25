use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Outgoing)]
struct QuoteRequest {
    id: u64,
}

#[derive(Serialize, Deserialize, Outgoing)]
#[outgoing(name = "quotes.done")]
struct Quote {
    price: u64,
}

async fn start(app: RustStream) {
    let _ = TestApp::with(app, |t| {
        t.broker::<MemoryBroker>()
            .respond("quotes.request", |request: &QuoteRequest| Quote {
                price: request.id,
            });
    })
    .await;
}

fn main() {
    let _ = start;
}
