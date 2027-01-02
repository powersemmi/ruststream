//! Runs the conformance harness against the reference `MemoryBroker` impl.
//!
//! If this test fails, either `MemoryBroker` regressed or the harness expectations are
//! inconsistent.

use ruststream::conformance::requests::{self, Requests, Responds, SendsRequests, SuiteNames};
use ruststream::conformance::{capabilities, harness, lifecycle, retry};
use ruststream::memory::prelude::*;
use ruststream::testing::Backlog;
use ruststream::{Buffered, StartAt};

use crate::one_at_a_time::OneAtATime;

/// The suites that read a broker's publish log back - the routing contract's log check and the
/// seeking capability - need a broker that keeps one.
fn replaying() -> MemoryBroker<Retaining> {
    MemoryBroker::retaining(Retention::Messages(nonzero!(64)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_conformance_suite() {
    harness::run_suite(replaying).await;
}

// `make_source` / `make_publisher` must stay closures: their bounds are higher-ranked
// (`Fn(&str) -> _` / `Fn(&B) -> _`), so a bare method path - which binds one concrete lifetime -
// would not type-check.
#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_lifecycle() {
    harness::lifecycle(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

// Every broker the factory builds is a clone of one bus, so the second connection reaches what the
// first one published, the way two connections reach one server.
#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_flushes_at_shutdown() {
    let bus = MemoryBroker::new();
    lifecycle::shutdown_flushes(
        move || bus.clone(),
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
        Backlog::Missed,
    )
    .await;
}

// The connected form is a cheap, cloneable handle on the bus.
#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_clones_close_with_the_original() {
    lifecycle::shared_handle_closes(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_requester_suite() {
    capabilities::requester(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.requester(),
        |broker| broker.publisher(),
    )
    .await;
}

/// The app the request suites drive, as a broker crate writes it.
// The suite hands the names over.
#[allow(clippy::needless_pass_by_value)]
fn requests_app(names: SuiteNames, requesting: SendsRequests, responding: Responds) -> impl App {
    RustStream::new(AppInfo::new("requests", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(subscriber(MemorySource::new(names.orders()), requesting).build())
            .out(Requests, Request)
            .include(
                subscriber(MemorySource::new(names.requests()), responding)
                    .reply()
                    .to(names.unrouted().to_owned())
                    .build(),
            )
            .out_reply(Publish)
            .transform(ToRequester)
    })
}

#[test]
fn memory_broker_responds_to_requests_in_process() {
    requests::in_process::<MemoryBroker, _, _>(requests_app);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_responds_to_requests_live() {
    requests::live::<MemoryBroker, _, _>(requests_app).await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_batches_suite() {
    capabilities::batches(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_transactions_suite() {
    capabilities::transactions(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_owned_transactions_suite() {
    capabilities::owned_transactions(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_seeking_with_backlog_suite() {
    capabilities::seeking_with_backlog(
        || MemoryBroker::retaining(Retention::Messages(nonzero!(1000))),
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
        nonzero!(1000),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_broker_passes_seeking_suite() {
    capabilities::seeking(
        replaying,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

/// The in-memory broker has no network address and no binding, so nothing it describes can leak a
/// password. A broker configured from a URL runs this with the password it was configured with.
#[test]
fn memory_broker_describes_without_credentials() {
    harness::describes_without_credentials(
        &MemoryBroker::new(),
        &MemorySource::new("orders"),
        "hunter2",
    );
}

// Every descriptor of the broker declares that it counts its deliveries, so each is held to it.
#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_source_counts_its_deliveries() {
    retry::counted(
        MemoryBroker::new,
        |name| MemorySource::new(name),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_pattern_counts_its_deliveries() {
    // The suite's name is one token, which `*` reads.
    retry::counted(
        MemoryBroker::new,
        |_| MemoryPattern::new("*"),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_name_counts_its_deliveries() {
    retry::counted(
        MemoryBroker::new,
        |name| Name::new(name.to_owned()),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure, clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// `Buffered` wraps a subscriber without batches of its own.
async fn a_buffered_source_counts_its_deliveries() {
    retry::counted(
        MemoryBroker::new,
        |name| Buffered::new(OneAtATime(MemorySource::new(name))),
        |broker| broker.publisher(),
    )
    .await;
}

#[allow(clippy::redundant_closure_for_method_calls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_opened_at_a_position_counts_its_deliveries() {
    retry::counted(
        replaying,
        |name| StartAt::new(MemorySource::new(name), MemoryPosition::start()),
        |broker| broker.publisher(),
    )
    .await;
}
