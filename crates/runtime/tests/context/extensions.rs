//! Integration tests for the typed per-delivery `Context`: a broker-contributed field (the
//! in-memory broker's log position) reaching the handler by key, and a middleware-written scratch
//! value reaching a downstream handler and being isolated per delivery.
//!
//! What a delivery context carries never leaves the handler, so each handler shows what it read in
//! a reply or in how it settles.

use crate::common;

use common::Order;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use ruststream::memory::prelude::*;
use ruststream::runtime::{Handler, Layer};
use ruststream::testing::{Outcome, TestApp};
use ruststream::{BuildContext, Field, FieldMut, Outgoing};
use serde::{Deserialize, Serialize};

/// What a handler read out of its delivery context.
#[derive(Debug, Outgoing, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
struct Seen {
    value: usize,
}

#[subscriber("orders", reply("positions"))]
async fn locate(_order: &Order, Ctx(at): Ctx<Position>) -> Result<Seen, HandlerOutcome> {
    match at {
        MemoryPosition::Sequence(value) => Ok(Seen { value }),
        _ => Err(HandlerOutcome::drop()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broker_contributed_field_reaches_handler_by_key() {
    let app = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(
        MemoryBroker::retaining(Retention::Messages(nonzero!(8))),
        |b| b.include(locate),
    );
    let tb = TestApp::start(app).await.expect("startup failed");

    for id in [1, 2] {
        tb.message(&Order { id })
            .to("orders")
            .publish()
            .await
            .expect("publish");
    }

    let handle = tb.broker::<MemoryBroker<Retaining>>();
    handle
        .subscriber("orders")
        .assert_called(2)
        .settled(HandlerOutcome::ack());
    // Each delivery is built a fresh context from its own message, so each sees its own position.
    assert_eq!(
        handle.published::<Seen>("positions").decoded(),
        [Seen { value: 0 }, Seen { value: 1 }]
    );
}

/// A per-delivery scratch context a middleware writes and a downstream handler reads.
#[derive(Default)]
struct Scratch {
    stamp: Option<u32>,
}

// Reads nothing off the message: each delivery starts from a fresh default, which is what makes
// the value isolated per delivery.
impl<M: ?Sized> BuildContext<M> for Scratch {
    fn build(_msg: &M) -> Self {
        Self::default()
    }
}

/// The key reading / writing the middleware stamp.
#[derive(Clone, Copy)]
struct Stamp;

impl Field<Scratch> for Stamp {
    type Value<'a> = Option<&'a u32>;
    fn get(self, cx: &Scratch) -> Option<&u32> {
        cx.stamp.as_ref()
    }
}

impl FieldMut<Scratch> for Stamp {
    type Owned = u32;
    fn set(self, cx: &mut Scratch, value: u32) {
        cx.stamp = Some(value);
    }
}

/// A layer that writes the scratch stamp before the inner handler runs, asserting first that no
/// stamp survived from a previous delivery (proving per-delivery isolation through the dispatch
/// loop).
struct StampLayer {
    counter: Arc<AtomicU32>,
}

struct StampHandler<H> {
    inner: H,
    counter: Arc<AtomicU32>,
}

impl<H> Layer<H> for StampLayer {
    type Handler = StampHandler<H>;

    fn layer(&self, inner: H) -> StampHandler<H> {
        StampHandler {
            inner,
            counter: Arc::clone(&self.counter),
        }
    }
}

impl<M, H> Handler<M, Scratch> for StampHandler<H>
where
    M: Sync,
    H: Handler<M, Scratch>,
{
    async fn handle(&self, msg: &M, ctx: &mut Context<'_, Scratch>) -> HandlerOutcome {
        // No value should survive from a previous delivery: the dispatch loop builds a fresh
        // context each time.
        assert!(
            ctx.context(Stamp).is_none(),
            "scratch leaked across deliveries"
        );
        let n = self.counter.fetch_add(1, Ordering::SeqCst);
        ctx.set(Stamp, n);
        self.inner.handle(msg, ctx).await
    }
}

/// Settles by the stamp it reads, so the outcomes tell which value each delivery saw.
#[subscriber("orders")]
async fn stamped(_order: &Order, ctx: &mut Context<'_, Scratch>) -> HandlerOutcome {
    match ctx.context(Stamp) {
        Some(0) => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn middleware_written_scratch_reaches_downstream_handler_and_is_isolated() {
    let counter = Arc::new(AtomicU32::new(0));
    let router = Router::<MemoryBroker>::new()
        .include(stamped)
        .layer(StampLayer {
            counter: Arc::clone(&counter),
        });
    let app = RustStream::new(AppInfo::new("svc", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include_router(router));
    let tb = TestApp::start(app).await.expect("startup failed");

    for id in [1, 2] {
        tb.message(&Order { id })
            .to("orders")
            .publish()
            .await
            .expect("publish");
    }

    assert_eq!(
        tb.broker::<MemoryBroker>().subscriber("orders").outcomes(),
        [Outcome::Ack, Outcome::Drop]
    );
}
