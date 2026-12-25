//! A reply definition on a router of the local family, opened against the local in-memory
//! broker and run in one future: the reply leaves through the codec to the broker.

#![cfg(feature = "json")]
// The run holds the bus's `!Send` subscriber on purpose: that is the family under test.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::future::ready;

use crate::local_run::run_one;
use ruststream_core::Broker;
use ruststream_memory::local::{LocalMemoryBroker, LocalMemoryPublish, LocalMemorySource};
use ruststream_runtime::{
    Context, ContextKind, Deserialized, Handle, HandlerOutcome, Input, OpenRoutes, Outgoing,
    PublishTransform, Reads, Router, ScopeDelivery, SoloDeserialized, subscriber,
};

/// A request as its bytes, viewed in place.
struct Request<'a>(&'a [u8]);

impl Deserialized for Request<'_> {
    type Output<'a> = Request<'a>;
    type Error = Infallible;

    fn from_payload(payload: &[u8]) -> Result<Request<'_>, Infallible> {
        Ok(Request(payload))
    }
}

impl Input for Request<'_> {
    type Axis = SoloDeserialized<Request<'static>>;
}

/// Answers a request with its bytes as text, which the reply codec encodes.
struct Echo;

impl Handle<Request<'_>, String> for Echo {
    fn handle(
        &self,
        request: &Request<'_>,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<String, HandlerOutcome>> {
        ready(Ok(String::from_utf8_lossy(request.0).into_owned()))
    }
}

/// A reply transform: stamps every reply it sees with the header `stamped`.
#[derive(Clone)]
struct Stamp;

impl<K: ContextKind, Options> PublishTransform<K, Options> for Stamp {
    type Destination = Reads;

    fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
        out.headers_mut().insert("stamped", "yes");
    }
}

#[tokio::test]
async fn an_encoded_reply_leaves_through_the_codec_to_a_local_broker() {
    let connected = LocalMemoryBroker::<4>::new()
        .connect()
        .await
        .expect("the bus connects");
    let opened = Router::<LocalMemoryBroker<4>, _, _, _, _>::local()
        .include(
            subscriber(LocalMemorySource::new("requests"), Echo)
                .reply()
                .to("responses")
                .build(),
        )
        .out_reply(LocalMemoryPublish)
        .transform(Stamp)
        .build()
        .open(&connected, &ScopeDelivery::new())
        .await
        .expect("the route opens");

    let response = run_one(&connected, opened, "requests", b"ping", "responses").await;

    assert_eq!(response.payload, b"\"ping\"");
    assert_eq!(
        response.headers.get_str("stamped"),
        Some("yes"),
        "the reply transform's header"
    );
    assert_eq!(response.detached, 0, "work detached by the delivery");
}
