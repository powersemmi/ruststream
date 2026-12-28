// An extractor of the service's own reads one app state, and the app has another: the error names
// the extractor and the state at the mount.
use std::convert::Infallible;

use ruststream::memory::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

struct Tenants;

struct Metrics;

struct Tenant;

impl<C: Send> FromContext<C, Tenants> for Tenant {
    type Rejection = HandlerOutcome;

    async fn from_context(_: &mut Context<'_, C, Tenants>) -> Result<Self, HandlerOutcome> {
        Ok(Tenant)
    }
}

#[subscriber("orders")]
async fn on_order(order: &Order, _tenant: Tenant) -> HandlerOutcome {
    let _ = order.id;
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Metrics))
        .with_broker(MemoryBroker::new(), |b| b.include(on_order));
}
