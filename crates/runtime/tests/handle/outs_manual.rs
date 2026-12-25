//! The macro-free counterpart of `handle/outs.rs`: marker-identified `Out` slots written out
//! as bodies - multi-slot binding by marker, the harness's per-slot capture, and the
//! broker-defined capability extension through the arena's transparent entry.
//!
//! Slot markers and the entry-generic body are all ordinary trait impls, so a handler with
//! several injected publishers is reachable with the attribute off. The include site binds what
//! the body's arena declares: the marker list comes from the impl, and the input kind follows the
//! body's own parameter, so the raw-input one needs nothing else.

use std::convert::Infallible;

use crate::common;

use super::shard_router::{ShardPolicy, ShardRoutes, sent};
use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

// `#[derive(Deserialized)]` by hand: the payload view the slot-publishing body takes, and the
// input spelling that routes it onto the codec-free lane.
struct Frame<'a>(&'a [u8]);

impl Deserialized for Frame<'_> {
    type Output<'a> = Frame<'a>;
    type Error = Infallible;

    fn from_payload(payload: &[u8]) -> Result<Frame<'_>, Self::Error> {
        Ok(Frame(payload))
    }
}

impl Input for Frame<'_> {
    type Axis = SoloDeserialized<Frame<'static>>;
}

/// The message the slot publishes carry; it declares no name, so each call site names one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
struct Event {
    id: u64,
}

impl OutgoingDestination for Event {
    type Form = CallerName;
}

impl MessageHeaders for Event {
    type Contract = NoHeaders;
}

/// Bytes published as themselves: what the transcoding body sends when the payload is a frame
/// rather than a model. Written out the way `#[derive(Outgoing, Serialized)]` would write it,
/// and declaring no name, so each call site keeps naming one.
struct Wire(Vec<u8>);

impl Wire {
    fn of(bytes: impl AsRef<[u8]>) -> Self {
        Self(bytes.as_ref().to_vec())
    }
}

impl Serialized for Wire {
    type Error = Infallible;

    fn wire_bytes(&self, _buf: &mut BytesMut) -> Result<WireBytes<'_>, Infallible> {
        Ok(WireBytes::Own(&self.0))
    }
}

impl MessageWire for Wire {
    type Wire = SerializedWire;
}

impl OutgoingDestination for Wire {
    type Form = CallerName;
}

impl MessageHeaders for Wire {
    type Contract = NoHeaders;
}

// `#[derive(OutSlot)]` by hand: a unit struct plus the marker's name, which is what the startup
// diagnostics and the harness's per-slot assertions address the slot by.
struct Encoded;

impl OutSlot for Encoded {
    const NAME: &'static str = "Encoded";
    type Destination = Reads;
}

struct Audit;

impl OutSlot for Audit {
    const NAME: &'static str = "Audit";
    type Destination = Reads;
}

// The `#[publishes(Wire)]` dictionary of both markers, by hand: the frame and its receipt are
// all that leaves either slot.
impl PublishedThrough<Encoded> for Wire {}

impl PublishedThrough<Audit> for Wire {}

/// Two slots in one handler; no broker publisher type appears anywhere in the body.
struct Transcode;

impl<'p, E, A> Handle<Frame<'p>, (), Outs<(E, A)>> for Transcode
where
    E: OutEntry<Encoded, Wire: Publisher>,
    A: OutEntry<Audit, Wire: Publisher>,
{
    async fn handle(
        &self,
        chunk: &Frame<'p>,
        outs: &Outs<(E, A)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let mut headers = HeaderMap::new();
        headers.insert("source", "slots.in");
        if outs
            .get(Encoded)
            .message(&Wire::of(chunk.0))
            .with_headers(headers)
            .to("slots.encoded")
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        let receipt = chunk.0.len().to_be_bytes();
        if outs
            .get(Audit)
            .message(&Wire::of(receipt))
            .to("slots.audit")
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// The slots bind by marker, in either order, and the harness captures per slot (with headers).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slots_bind_by_marker_and_capture_per_slot() {
    // Deliberately bound in the opposite of the marker-list order.
    let app =
        RustStream::new(AppInfo::new("slots", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(subscriber("slots.in", Transcode).build())
                .out(Audit, Publish)
                .out(Encoded, Publish)
        });
    let tb = TestApp::start(app).await.expect("harness start");

    // --8<-- [start:slot_capture]
    tb.broker::<MemoryBroker>()
        .message(&Wire::of(b"frame"))
        .to("slots.in")
        .publish()
        .await
        .expect("publish");

    let encoded = tb.out::<Encoded>().assert_called_once().with_raw(b"frame");
    let recorded = &encoded.messages()[0];
    assert_eq!(recorded.name(), "slots.encoded");
    assert_eq!(
        recorded.headers().get("source"),
        Some(b"slots.in".as_slice()),
    );
    tb.out::<Audit>()
        .assert_called_once()
        .with_raw(5u64.to_be_bytes().as_slice());
    // --8<-- [end:slot_capture]

    // The broker's publish log sees the same messages; the slot view only adds attribution.
    tb.broker::<MemoryBroker>()
        .published::<Event>("slots.encoded")
        .assert_called_once();
}

/// The body leaves the wired live value generic and bounds it with the broker-defined
/// capability, exactly as the attribute's `Out<impl ShardRoutes>` does.
struct RouteShard;

struct Routes;

impl OutSlot for Routes {
    const NAME: &'static str = "Routes";
    type Destination = Reads;
}

impl<L> Handle<common::Event, (), Outs<(L,)>> for RouteShard
where
    L: OutEntry<Routes, Wire: ShardRoutes>,
{
    async fn handle(
        &self,
        event: &common::Event,
        outs: &Outs<(L,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        if sent(outs.get(Routes), event).await {
            Ok(())
        } else {
            Err(HandlerOutcome::retry())
        }
    }
}

/// A broker-defined capability rides the slot machinery end to end; its publishes bypass the
/// slot attribution (they leave through the unwrapped live value) and land in the broker's
/// publish log, the documented boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_defined_capability_extends_the_slot_vocabulary() {
    let app = RustStream::new(AppInfo::new("slots-routes", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(subscriber("slots.sharded", RouteShard).build())
                .out(Routes, ShardPolicy)
        },
    );
    let tb = TestApp::start(app).await.expect("harness start");

    for id in [2u64, 3u64] {
        tb.message(&common::Event { id })
            .to("slots.sharded")
            .publish()
            .await
            .expect("publish");
    }

    tb.broker::<MemoryBroker>()
        .published::<common::Event>("slots.route.even")
        .assert_called_once()
        .with(&common::Event { id: 2 });
    tb.broker::<MemoryBroker>()
        .published::<common::Event>("slots.route.odd")
        .assert_called_once()
        .with(&common::Event { id: 3 });
    // The live value's publishes are not attributed to the slot: the capture boundary.
    tb.out::<Routes>().assert_not_called();
}
