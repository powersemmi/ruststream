//! The same service says its publisher writes headers: a broker whose publisher writes none is
//! refused.
#[path = "../support/bare_queue.rs"]
mod bare_queue;

use bare_queue::{BareBroker, Trace};
use ruststream::memory::prelude::*;
use ruststream::{
    AddressedCopies, Connected, DefaultPublish, Headered, PayloadForm, PublishPolicy, Publisher,
    SendBroker, Subscribe,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Order {
    id: u64,
}
#[derive(Serialize, Outgoing)]
struct Receipt {
    id: u64,
}
#[subscriber("orders", reply("receipts"))]
async fn confirm(order: &Order) -> Receipt {
    Receipt { id: order.id }
}
#[subscriber("audit")]
async fn audit(order: &Order) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn broker_layered<B>(broker: B) -> impl App
where
    B: SendBroker + 'static,
    Connected<B>: DefaultPublish + Subscribe<Copies = AddressedCopies> + Send + Sync + 'static,
    <Connected<B> as Subscribe>::Subscriber: Send + Sync + 'static,
    <Connected<B> as DefaultPublish>::Policy: Send + 'static,
    <<Connected<B> as DefaultPublish>::Policy as PublishPolicy<Connected<B>>>::Live:
        Publisher<Payload: PayloadForm<Envelope = Headered>> + Send + Sync + 'static,
{
    RustStream::new(AppInfo::new("a", "1"))
        .publish_layer(Trace)
        .with_broker(broker, |b| b.include(audit).include(confirm))
}

fn main() {
    let _ = broker_layered(BareBroker::default());
}
