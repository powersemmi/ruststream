//! A reply the broker refuses: the request is acknowledged and the log names what was lost.

use std::error::Error;
use std::future::ready;
use std::io;

use ruststream::memory::MemoryPublish;
use ruststream::memory::prelude::*;
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline};
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

use crate::log_capture::Captured;

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Request {
    id: u64,
}

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Receipt {
    id: u64,
}

#[subscriber("requests", reply("receipts"))]
async fn receipt(request: &Request) -> Receipt {
    Receipt { id: request.id }
}

#[derive(Clone)]
struct Refuses;

impl PublishLayer for Refuses {
    fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        _out: &'a mut Outgoing<'_>,
        _next: PublishNext<'a, N, P>,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a {
        ready(Err(io::Error::other("refused").into()))
    }
}

/// The handler already did its work, so the request is not asked for again.
#[tokio::test]
async fn a_failed_reply_publish_acks_and_names_the_reply_channel() {
    let captured = Captured::default();
    let _installed = captured.install();
    let app = RustStream::new(AppInfo::new("reply-failure", "0.1.0"))
        .publish_layer(Refuses)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(receipt).out_reply(MemoryPublish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    tb.broker::<MemoryBroker>()
        .message(&Request { id: 5 })
        .to("requests")
        .publish()
        .await
        .expect("publish");

    tb.broker::<MemoryBroker>()
        .subscriber("requests")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    let lines = captured.lines_with("publishing the message failed and is not repeated; the message is lost unless the broker took it");
    assert_eq!(lines.len(), 1, "{lines:?}");
    for needle in [
        "subscription=requests",
        "destination=receipts",
        "error=refused",
        "Receipt",
    ] {
        assert!(lines[0].contains(needle), "{needle}: {}", lines[0]);
    }
}
