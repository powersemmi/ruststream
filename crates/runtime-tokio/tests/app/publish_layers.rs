//! An app taken by a function generic over its publish layers.

use std::error::Error;

use ruststream::memory::MemoryPublisher;
use ruststream::memory::prelude::*;
use ruststream::runtime::{
    Identity, OutPipeline, Outgoing as WireOut, PublishLayer, PublishNext, PublishPipeline, Setup,
};
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, Outgoing, schemars::JsonSchema)]
struct Order {
    id: u32,
}

#[derive(Debug, Deserialize, Serialize, Outgoing, schemars::JsonSchema)]
struct Receipt {
    id: u32,
}

#[derive(Clone)]
struct Tag;

impl PublishLayer for Tag {
    async fn on_publish<'a, Next: PublishPipeline, Sender: Publisher>(
        &'a self,
        out: &'a mut WireOut<'_>,
        next: PublishNext<'a, Next, Sender>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("x-seen", "a");
        next.run(out).await
    }
}

#[subscriber("generic.audit")]
async fn audit(_order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber("generic.orders", reply("generic.receipts"))]
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

fn orders<P>(app: RustStream<Identity, (), P, Setup>) -> impl App<State = ()>
where
    P: PublishPipeline + OutPipeline<MemoryPublisher> + Clone + Send + 'static,
{
    app.with_broker(MemoryBroker::new(), |b| b.include(audit).include(confirm))
}

/// The `x-seen` of the one reply, empty where no layer wrote it.
fn reply_seen(tb: &TestApp<()>) -> String {
    tb.broker::<MemoryBroker>()
        .published::<Receipt>("generic.receipts")
        .assert_called_once()
        .messages()[0]
        .headers()
        .get_str("x-seen")
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generic_function_mounts_on_an_app_with_and_without_a_publish_layer()
-> Result<(), Box<dyn Error>> {
    let info = || AppInfo::new("generic", "0.1.0");

    let layered = TestApp::start(orders(RustStream::new(info()).publish_layer(Tag))).await?;
    layered
        .message(&Order { id: 1 })
        .to("generic.orders")
        .publish()
        .await?;
    assert_eq!(reply_seen(&layered), "a");
    layered.shutdown().await?;

    let bare = TestApp::start(orders(RustStream::new(info()))).await?;
    bare.message(&Order { id: 1 })
        .to("generic.orders")
        .publish()
        .await?;
    assert_eq!(reply_seen(&bare), "");
    bare.shutdown().await?;
    Ok(())
}
