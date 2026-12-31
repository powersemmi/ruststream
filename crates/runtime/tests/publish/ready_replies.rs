//! A reply that carries its own bytes passes the publish layers like any other publish, and leaves
//! without a layer that needs headers where its destination is known to keep none.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use ruststream::memory::prelude::*;
use ruststream::memory::{ConnectedMemoryBroker, MemoryPublisher};
use ruststream::runtime::{
    BareOutgoing, BarePublishLayer, BarePublishNext, Outgoing, PublishDynLayer, PublishDynNext,
    PublishDynStack, PublishLayer, PublishNext, PublishPipeline,
};
use ruststream::testing::TestApp;
use ruststream::{FromFramework, OutgoingFor, PairError, PublishMessageError, PublishOutcome};
use thiserror::Error;

use crate::bare_queue::BarePublish;
use crate::common::{Order, Receipt};
use crate::log_capture;

const REFUSED: &str = "the broker refuses the reply";

/// The reply that carries its own bytes.
#[derive(Outgoing, Serialized)]
struct Export(Vec<u8>);

/// What the `.error` of a handler was told: the destination, the bytes and the `origin` header.
type Told = Arc<Mutex<Vec<(String, Vec<u8>, Option<String>)>>>;

/// What the `.error` of a handler was told: the destination and the cause.
type Causes = Arc<Mutex<Vec<(String, String)>>>;

fn export_of(order: &Order) -> Export {
    Export(order.id.to_string().into_bytes())
}

#[subscriber("ready.requests", reply("ready.exports"))]
async fn export(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("ready.bare.requests", reply("bare.ready.exports"))]
async fn export_bare_name(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("ready.watched", reply("ready.watched.exports"))]
async fn export_watched(order: &Order, ctx: &mut Context<'_, (), Told>) -> Export {
    let told = ctx.state().clone();
    ctx.after(HandlerOutcome::ack())
        .error(async move |failures: Failures| {
            for failed in failures {
                let (_, message) = failed.into_parts();
                let (destination, payload, headers) = message.into_parts();
                told.lock().expect("told").push((
                    destination,
                    payload.expect("the bytes").to_vec(),
                    headers.get_str("origin").map(str::to_owned),
                ));
            }
        });
    export_of(order)
}

// Each warning test reads the log for names of its own.
#[subscriber("ready.warned.declared", reply("bare.warned.declared"))]
async fn export_warned_declared(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("ready.warned.named", reply("bare.warned.named"))]
async fn export_warned_named(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("ready.listed.declared", reply("bare.listed.declared"))]
async fn export_listed_declared(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("ready.listed.named", reply("bare.listed.named"))]
async fn export_listed_named(order: &Order) -> Export {
    export_of(order)
}

/// Records the cause of each lost reply.
fn record_causes(causes: &Causes, failures: Failures) {
    for failed in failures {
        let (error, message) = failed.into_parts();
        causes
            .lock()
            .expect("causes")
            .push((message.destination().to_owned(), error.to_string()));
    }
}

#[subscriber("strict.ready.watched", reply("strict.ready.watched.exports"))]
async fn strict_ready_watched(order: &Order, ctx: &mut Context<'_, (), Causes>) -> Export {
    let causes = ctx.state().clone();
    ctx.after(HandlerOutcome::ack())
        .error(async move |failures: Failures| record_causes(&causes, failures));
    export_of(order)
}

#[subscriber("strict.encoded.watched", reply("strict.encoded.watched.receipts"))]
async fn strict_encoded_watched(order: &Order, ctx: &mut Context<'_, (), Causes>) -> Receipt {
    let causes = ctx.state().clone();
    ctx.after(HandlerOutcome::ack())
        .error(async move |failures: Failures| record_causes(&causes, failures));
    Receipt { id: order.id }
}

#[subscriber("strict.ready.silent", reply("strict.ready.silent.exports"))]
async fn strict_ready_silent(order: &Order) -> Export {
    export_of(order)
}

#[subscriber("strict.encoded.silent", reply("strict.encoded.silent.receipts"))]
async fn strict_encoded_silent(order: &Order) -> Receipt {
    Receipt { id: order.id }
}

/// Writes a header.
#[derive(Clone)]
struct Origin;

impl PublishLayer for Origin {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.headers_mut().insert("origin", "billing");
        next.run(out).await
    }
}

/// Appends its byte to the payload, so the bytes spell the layers in the order they ran.
#[derive(Clone)]
struct Frame(u8);

impl BarePublishLayer for Frame {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        mut out: BareOutgoing<'a, '_>,
        next: BarePublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        out.payload_mut().extend_from_slice(&[self.0]);
        next.run(out).await
    }
}

/// Refuses every publish to an export.
#[derive(Clone)]
struct Refusing;

impl PublishLayer for Refusing {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        if out.name().ends_with("exports") {
            return Err(io::Error::other(REFUSED).into());
        }
        next.run(out).await
    }
}

/// Writes a header, from a list built at run time.
struct OriginInList;

impl PublishDynLayer for OriginInList {
    fn on_publish<'a>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishDynNext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'a>> {
        out.headers_mut().insert("origin", "billing");
        next.run(out)
    }
}

/// A list holding a header layer and one that writes none.
fn list() -> PublishDynStack {
    let layers: [Arc<dyn PublishDynLayer>; 2] = [Arc::new(OriginInList), Arc::new(Frame(b'f'))];
    PublishDynStack::new(layers)
}

/// Picks the envelope by the destination's name: `bare.` names have no headers, and a message
/// that carries some there is refused.
#[derive(Clone)]
struct ByName(MemoryPublisher, HeaderMap);

impl Publisher for ByName {
    type Payload = <MemoryPublisher as Publisher>::Payload;
    type Error = io::Error;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Self::Payload> {
        if !self.carries_headers(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::Error::other(REFUSED)));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        Some(&self.1)
    }

    fn carries_headers(&self, destination: &str) -> bool {
        !destination.starts_with("bare.")
    }
}

/// A [`ByName`] publisher with a base of its own, or an empty one.
#[derive(Clone, Copy)]
struct ByNamePolicy {
    base: bool,
}

const NAMED: ByNamePolicy = ByNamePolicy { base: false };
const BASED: ByNamePolicy = ByNamePolicy { base: true };

impl PublishPolicy<ConnectedMemoryBroker> for ByNamePolicy {
    type Live = ByName;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<ByName, PairError>> {
        let mut base = HeaderMap::new();
        if self.base {
            base.insert("tenant", "acme");
        }
        ready(Ok(ByName(connected.publisher(), base)))
    }
}

/// What [`Strict`] refuses a header with.
#[derive(Debug, Error)]
enum StrictError {
    #[error("header `{header}` cannot be carried to `{destination}`")]
    HeaderNotCarried { header: String, destination: String },
    #[error(transparent)]
    Memory(#[from] MemoryError),
}

/// Keeps no headers and does not say so: its answer to `carries_headers` is the default. Counts
/// what it was asked to send.
#[derive(Clone)]
struct Strict(MemoryPublisher, Arc<AtomicUsize>);

impl Publisher for Strict {
    type Payload = <MemoryPublisher as Publisher>::Payload;
    type Error = StrictError;
    type Options = <MemoryPublisher as Publisher>::Options;

    async fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Self::Payload> {
        self.1.fetch_add(1, Ordering::SeqCst);
        if let Some((header, _)) = msg.headers().iter().next() {
            let refused = StrictError::HeaderNotCarried {
                header: header.to_owned(),
                destination: msg.name().to_owned(),
            };
            return Err(PublishMessageError::new(refused));
        }
        self.0
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(failed.into_parts().0.into()))
    }
}

#[derive(Clone, Default)]
struct StrictPublish(Arc<AtomicUsize>);

impl PublishPolicy<ConnectedMemoryBroker> for StrictPublish {
    type Live = Strict;

    fn pair(
        self,
        connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Strict, PairError>> {
        ready(Ok(Strict(connected.publisher(), self.0)))
    }
}

/// Refuses every reply and hands it back.
#[derive(Clone)]
struct Returning;

impl Publisher for Returning {
    type Payload = <MemoryPublisher as Publisher>::Payload;
    type Error = io::Error;
    type Options = ();

    fn send<'msg>(
        &self,
        msg: OutgoingFor<'msg, Self::Payload>,
        _options: Option<&()>,
        _by: FromFramework,
    ) -> impl Future<Output = PublishOutcome<'msg, io::Error, Self::Payload>> {
        ready(Err(PublishMessageError::with_message(
            io::Error::other(REFUSED),
            msg,
        )))
    }
}

#[derive(Clone, Copy)]
struct ReturningPublish;

impl PublishPolicy<ConnectedMemoryBroker> for ReturningPublish {
    type Live = Returning;

    fn pair(
        self,
        _connected: &ConnectedMemoryBroker,
    ) -> impl Future<Output = Result<Returning, PairError>> {
        ready(Ok(Returning))
    }
}

fn info() -> AppInfo {
    AppInfo::new("ready", "0.1.0")
}

async fn request<S: Send + Sync + 'static>(tb: &TestApp<S>, to: &str) {
    tb.message(&Order { id: 7 })
        .to(to)
        .publish()
        .await
        .expect("publish failed");
    tb.settle().await.expect("settle failed");
}

/// The one reply sent to `name`: its bytes, and its headers.
fn sent<S: Send + Sync + 'static>(tb: &TestApp<S>, name: &str) -> (Vec<u8>, HeaderMap) {
    let published = tb.broker::<MemoryBroker>().published::<Order>(name);
    let published = published.assert_called_once();
    let message = &published.messages()[0];
    (message.payload().to_vec(), message.headers().clone())
}

/// The logged lines of `subscription` that hold `needle`.
fn logged(subscription: &str, needle: &str) -> Vec<String> {
    log_capture::shared_text()
        .lines()
        .filter(|line| line.contains(&format!("subscription={subscription} ")))
        .filter(|line| line.contains(needle))
        .map(str::to_owned)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_layer_runs_over_a_ready_reply() {
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| b.include(export));
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.requests").await;

    let (payload, headers) = sent(&tb, "ready.exports");
    assert_eq!(payload, b"7");
    assert_eq!(headers.get_str("origin"), Some("billing"));
}

// The continuation runs beside the settled delivery: on the test's own thread it has run by the
// time `settle` returns.
#[tokio::test(start_paused = true)]
async fn a_layer_that_refuses_stops_a_ready_reply_and_the_error_gets_its_bytes() {
    let told = Told::default();
    let state = told.clone();
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .publish_layer(Refusing)
        .with_broker(MemoryBroker::new(), |b| b.include(export_watched));
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.watched").await;

    tb.broker::<MemoryBroker>()
        .published::<Order>("ready.watched.exports")
        .assert_called(0);
    assert_eq!(
        *told.lock().expect("told"),
        [("ready.watched.exports".to_owned(), b"7".to_vec(), None)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn base_headers_reach_a_ready_reply() {
    let app = RustStream::new(info())
        .with_broker(MemoryBroker::new(), |b| b.include(export).out(Reply, BASED));
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.requests").await;

    let (payload, headers) = sent(&tb, "ready.exports");
    assert_eq!(payload, b"7");
    assert_eq!(headers.get_str("tenant"), Some("acme"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn base_headers_reach_a_ready_reply_under_a_layer() {
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| b.include(export).out(Reply, BASED));
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.requests").await;

    let (_, headers) = sent(&tb, "ready.exports");
    assert_eq!(headers.get_str("tenant"), Some("acme"));
    assert_eq!(headers.get_str("origin"), Some("billing"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_router_layer_runs_over_a_ready_reply_before_the_app_layer() {
    let app = RustStream::new(info())
        .publish_layer(Frame(b'a'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include_router(
                Router::new()
                    .publish_layer(Frame(b'r'))
                    .include(export)
                    .build(),
            )
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.requests").await;

    assert_eq!(sent(&tb, "ready.exports").0, b"7ra");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_layer_runs_over_a_ready_reply_of_a_publisher_without_headers() {
    let app = RustStream::new(info())
        .publish_layer(Frame(b'f'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_bare_name).out(Reply, BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.bare.requests").await;

    let (payload, headers) = sent(&tb, "bare.ready.exports");
    assert_eq!(payload, b"7f");
    assert!(headers.is_empty(), "{headers:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_layer_runs_over_a_ready_reply_to_a_name_without_headers() {
    let app = RustStream::new(info())
        .publish_layer(Frame(b'f'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_bare_name).out(Reply, NAMED)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.bare.requests").await;

    let (payload, headers) = sent(&tb, "bare.ready.exports");
    assert_eq!(payload, b"7f");
    assert!(headers.is_empty(), "{headers:?}");
}

/// The reply arrived with the bytes the layers that write no header left, and no header, and
/// startup named the layer it leaves without.
#[track_caller]
fn assert_left_out<S: Send + Sync + 'static>(
    tb: &TestApp<S>,
    subscription: &str,
    destination: &str,
    layer: &str,
) {
    let (payload, headers) = sent(tb, destination);
    assert_eq!(payload, b"7f", "the bytes of the reply");
    assert!(headers.is_empty(), "{headers:?}");
    let warnings = logged(
        subscription,
        "leave without the layer, so without the headers it writes",
    );
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    for field in [
        format!("destination={destination} "),
        format!("layer=\"{layer}\""),
        "Export".to_owned(),
    ] {
        assert!(warnings[0].contains(&field), "{field}: {warnings:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_layer_is_left_out_of_a_ready_reply_of_a_publisher_without_headers() {
    log_capture::record_shared();
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .publish_layer(Frame(b'f'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_warned_declared).out(Reply, BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.warned.declared").await;

    assert_left_out(
        &tb,
        "ready.warned.declared",
        "bare.warned.declared",
        "Origin",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_layer_is_left_out_of_a_ready_reply_to_a_name_without_headers() {
    log_capture::record_shared();
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .publish_layer(Frame(b'f'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_warned_named).out(Reply, NAMED)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.warned.named").await;

    assert_left_out(&tb, "ready.warned.named", "bare.warned.named", "Origin");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_header_layer_is_left_out_of_a_ready_reply_of_a_publisher_without_headers() {
    log_capture::record_shared();
    let app = RustStream::new(info())
        .publish_layer(list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_listed_declared).out(Reply, BarePublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.listed.declared").await;

    assert_left_out(
        &tb,
        "ready.listed.declared",
        "bare.listed.declared",
        "OriginInList",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_header_layer_is_left_out_of_a_ready_reply_to_a_name_without_headers() {
    log_capture::record_shared();
    let app = RustStream::new(info())
        .publish_layer(list())
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_listed_named).out(Reply, NAMED)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.listed.named").await;

    assert_left_out(
        &tb,
        "ready.listed.named",
        "bare.listed.named",
        "OriginInList",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_base_does_not_stop_a_ready_reply_to_a_name_without_headers() {
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(export_bare_name).out(Reply, BASED)
    });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.bare.requests").await;

    let (payload, headers) = sent(&tb, "bare.ready.exports");
    assert_eq!(payload, b"7");
    assert!(headers.is_empty(), "{headers:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_base_does_not_stop_a_ready_reply_under_a_layer_to_a_name_without_headers() {
    let app = RustStream::new(info())
        .publish_layer(Frame(b'f'))
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_bare_name).out(Reply, BASED)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.bare.requests").await;

    let (payload, headers) = sent(&tb, "bare.ready.exports");
    assert_eq!(payload, b"7f");
    assert!(headers.is_empty(), "{headers:?}");
}

// The continuation runs beside the settled delivery: on the test's own thread it has run by the
// time `settle` returns.
#[tokio::test(start_paused = true)]
async fn a_refused_ready_reply_reaches_the_error_as_it_was_sent() {
    let told = Told::default();
    let state = told.clone();
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(export_watched).out(Reply, ReturningPublish)
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "ready.watched").await;

    assert_eq!(
        *told.lock().expect("told"),
        [(
            "ready.watched.exports".to_owned(),
            b"7".to_vec(),
            Some("billing".to_owned())
        )]
    );
}

/// The delivery was handled once and acknowledged, the publisher was asked once, and nothing
/// reached `destination`.
#[track_caller]
fn assert_lost_once<S: Send + Sync + 'static>(
    tb: &TestApp<S>,
    subscription: &str,
    destination: &str,
    sends: &StrictPublish,
) {
    tb.broker::<MemoryBroker>()
        .subscriber(subscription)
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<MemoryBroker>()
        .published::<Order>(destination)
        .assert_called(0);
    assert_eq!(sends.0.load(Ordering::SeqCst), 1, "no resend");
}

fn cause_of(destination: &str) -> String {
    format!("header `origin` cannot be carried to `{destination}`")
}

// The continuation runs beside the settled delivery: on the test's own thread it has run by the
// time `settle` returns.
#[tokio::test(start_paused = true)]
async fn a_header_refused_by_an_undeclared_publisher_reaches_the_error_of_either_reply() {
    let causes = Causes::default();
    let state = causes.clone();
    let (ready_sends, encoded_sends) = (StrictPublish::default(), StrictPublish::default());
    let app = RustStream::new(info())
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(strict_ready_watched)
                .out(Reply, ready_sends.clone())
                .include(strict_encoded_watched)
                .out(Reply, encoded_sends.clone())
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for (subscription, destination, sends) in [
        (
            "strict.ready.watched",
            "strict.ready.watched.exports",
            &ready_sends,
        ),
        (
            "strict.encoded.watched",
            "strict.encoded.watched.receipts",
            &encoded_sends,
        ),
    ] {
        request(&tb, subscription).await;
        assert_lost_once(&tb, subscription, destination, sends);
        assert_eq!(
            causes.lock().expect("causes").pop(),
            Some((destination.to_owned(), cause_of(destination)))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_header_refused_by_an_undeclared_publisher_is_logged_for_either_reply() {
    log_capture::record_shared();
    let (ready_sends, encoded_sends) = (StrictPublish::default(), StrictPublish::default());
    let app = RustStream::new(info())
        .publish_layer(Origin)
        .with_broker(MemoryBroker::new(), |b| {
            b.include(strict_ready_silent)
                .out(Reply, ready_sends.clone())
                .include(strict_encoded_silent)
                .out(Reply, encoded_sends.clone())
        });
    let tb = TestApp::start(app).await.expect("startup failed");

    for (subscription, destination, sends) in [
        (
            "strict.ready.silent",
            "strict.ready.silent.exports",
            &ready_sends,
        ),
        (
            "strict.encoded.silent",
            "strict.encoded.silent.receipts",
            &encoded_sends,
        ),
    ] {
        request(&tb, subscription).await;
        assert_lost_once(&tb, subscription, destination, sends);
        let lines = logged(
            subscription,
            "publishing the message failed and is not repeated; the message is lost unless the broker took it",
        );
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains(&cause_of(destination)), "{lines:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undeclared_publisher_takes_a_ready_reply_no_layer_writes_to() {
    let sends = StrictPublish::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(strict_ready_silent).out(Reply, sends.clone())
    });
    let tb = TestApp::start(app).await.expect("startup failed");

    request(&tb, "strict.ready.silent").await;

    let (payload, headers) = sent(&tb, "strict.ready.silent.exports");
    assert_eq!(payload, b"7");
    assert!(headers.is_empty(), "{headers:?}");
    assert_eq!(sends.0.load(Ordering::SeqCst), 1);
}
