//! A publishing handler's decode failure, end to end over the memory broker: the
//! per-subscriber policy settles it. A reply the broker refuses is in `publishing/reply_failure.rs`.

use crate::common;
use ruststream::memory::prelude::*;
use ruststream::runtime::RustStreamError;
use ruststream::testing::TestApp;
use serde::Serialize;

use common::{Order, Wire};

/// What the handler below replies with: the id alone, under a declared name, because
/// a reply is published like any other message.
#[derive(Debug, Serialize, Outgoing)]
struct Acked(u32);

/// A publishing handler whose decode failure is declared fatal.
#[subscriber("pubff", reply("pubff.out"), on_failure(decode = fail_fast))]
async fn pubff(order: &Order) -> Acked {
    Acked(order.id)
}

/// `decode = fail_fast` on a publishing handler tears the service down, and the run reports it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fail_fast_decode_failure_tears_the_service_down() {
    let app = RustStream::new(AppInfo::new("pubff", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(pubff));
    let tb = TestApp::start(app).await.expect("startup failed");

    tb.message(&Wire::of(b"not json"))
        .to("pubff")
        .publish()
        .await
        .expect("publish failed");

    tb.broker::<MemoryBroker>()
        .subscriber("pubff")
        .assert_called_once()
        .assert_last_failed_to_decode();
    tb.assert_shut_down();
    let result = tb.shutdown().await;

    assert!(
        matches!(result, Err(RustStreamError::Dispatch(_))),
        "the run must report the failure, got {result:?}",
    );
}
