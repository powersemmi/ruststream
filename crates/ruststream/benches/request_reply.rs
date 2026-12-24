// The harness macros generate the group module, its items and the paths between them, and a
// benchmark function takes its setup value by value because the harness owns the drop; the
// crate's lints are written for the library surface, not for generated benchmark scaffolding.
#![allow(
    missing_docs,
    unused_qualifications,
    unreachable_pub,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    // The harness's generated batch holds its measurement lock across the measured work on
    // purpose; releasing it earlier would end the measurement.
    clippy::significant_drop_tightening
)]
//! A request and its response: the requester waits on a single-use inbox, and the reply goes back
//! to the inbox the request names, which `ToRequester` on the reply position reads off the
//! delivery. The request is encoded and the response decoded, as a service does.

mod common;

use std::hint::black_box;
use std::time::Duration;

use common::{MESSAGES, Order};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream::memory::MemoryRequester;
use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;

/// How long a request waits for its reply. Nothing here is slow, so the value only bounds a
/// hang; it never expires in a healthy run.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// The reply declares no destination, which is what lets the mount site's transform name one per
/// delivery; the clause's name is the fallback.
#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Confirmation {
    id: u64,
}

#[subscriber("orders", reply("confirmations"))]
async fn confirm(order: &Order) -> Confirmation {
    Confirmation {
        id: black_box(order.id),
    }
}

/// The request: the body every other scenario delivers.
#[derive(Debug, Serialize, Outgoing)]
#[outgoing(name = "orders", response = Confirmation)]
struct ConfirmationRequest {
    id: u64,
    quantity: u32,
}

/// The request side: a requester and the service that responds, not started yet.
struct Requests {
    runtime: Runtime,
    requester: MemoryRequester,
    messages: usize,
    app: RustStream,
}

fn app(messages: usize) -> Requests {
    let runtime = common::runtime();
    let broker = MemoryBroker::new();
    let app = RustStream::new(AppInfo::new("bench", "0.0.0")).with_broker(broker.clone(), |b| {
        b.include(confirm).out_reply(Publish).transform(ToRequester)
    });
    Requests {
        runtime,
        requester: broker.requester(),
        messages,
        app,
    }
}

#[library_benchmark(config = common::config(10, 27))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(requests: Requests) {
    let Requests {
        runtime,
        requester,
        messages,
        app,
    } = requests;
    let running = common::measure(|| runtime.block_on(app.start()).expect("the service starts"));
    common::measure(|| {
        runtime.block_on(async {
            for id in 0..messages {
                let response = requester
                    .message(&ConfirmationRequest {
                        id: 1_000_000 + id as u64,
                        quantity: 37,
                    })
                    .timeout(REPLY_TIMEOUT)
                    .request()
                    .response()
                    .await
                    .expect("a response");
                black_box(response.id);
            }
        });
    });
    drop(running);
}

library_benchmark_group!(name = request_reply; benchmarks = service);
main!(library_benchmark_groups = request_reply);
