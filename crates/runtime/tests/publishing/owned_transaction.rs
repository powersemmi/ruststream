//! Integration tests for the owned transaction kind: every `OwnedTransactions::transaction`
//! call opens an independent client buffer that commits atomically or is discarded, without
//! touching its sibling transactions or the handle's direct publishes.

use std::convert::Infallible;
use std::pin::pin;

use futures::{FutureExt, Stream, StreamExt};
use ruststream::Settle;
use ruststream::memory::{MemoryBroker, MemoryMessage};
use ruststream::{
    FromFramework, IncomingMessage, OutgoingMessage, OwnedTransactions, Publisher, Subscriber,
    Transaction,
};

/// Drains the next already-enqueued delivery (acking it), or `None` when the queue is empty.
/// Memory fanout is synchronous, so absence here proves nothing was published.
async fn drain_next<S>(stream: &mut S) -> Option<Vec<u8>>
where
    S: Stream<Item = Result<MemoryMessage, Infallible>> + Unpin,
{
    let msg = stream
        .next()
        .now_or_never()
        .flatten()?
        .expect("memory subscriber never errors");
    let payload = msg.payload().to_vec();
    msg.ack().await.expect("ack failed");
    Some(payload)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_transactions_commit_independently_and_atomically() {
    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("orders");
    let publisher = broker.publisher();

    let mut first = publisher.transaction().await.expect("first transaction");
    let mut second = publisher.transaction().await.expect("second transaction");

    first
        .send(
            OutgoingMessage::new("orders", b"first-a".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("publish into first failed");
    second
        .send(
            OutgoingMessage::new("orders", b"second-a".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("publish into second failed");
    first
        .send(
            OutgoingMessage::new("orders", b"first-b".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("publish into first failed");

    // The handle stays direct while both transactions are open.
    publisher
        .send(
            OutgoingMessage::new("orders", b"direct".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("direct publish failed");

    let mut stream = pin!(subscriber.stream());
    assert_eq!(
        drain_next(&mut stream).await.as_deref(),
        Some(b"direct".as_slice())
    );
    assert_eq!(
        drain_next(&mut stream).await,
        None,
        "buffered publishes became visible before commit"
    );

    // Settling one transaction publishes exactly its buffer, leaving the sibling untouched.
    second.commit().await.expect("second commit failed");
    assert_eq!(
        drain_next(&mut stream).await.as_deref(),
        Some(b"second-a".as_slice())
    );
    assert_eq!(
        drain_next(&mut stream).await,
        None,
        "the sibling transaction leaked into the commit"
    );

    first.commit().await.expect("first commit failed");
    for expected in [b"first-a".as_slice(), b"first-b".as_slice()] {
        assert_eq!(drain_next(&mut stream).await.as_deref(), Some(expected));
    }
    assert_eq!(drain_next(&mut stream).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_discards_the_owned_buffer() {
    let broker = MemoryBroker::new();
    let mut subscriber = broker.subscribe("orders");
    let publisher = broker.publisher();

    let mut txn = publisher.transaction().await.expect("transaction failed");
    txn.send(
        OutgoingMessage::new("orders", b"gone".as_slice()),
        None,
        FromFramework::__VALUE,
    )
    .await
    .expect("publish into the transaction failed");
    txn.abort().await.expect("abort failed");

    let mut stream = pin!(subscriber.stream());
    assert_eq!(
        drain_next(&mut stream).await,
        None,
        "aborted publish became visible"
    );

    // The handle is unaffected by the settled transaction.
    publisher
        .send(
            OutgoingMessage::new("orders", b"kept".as_slice()),
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("direct publish failed");
    assert_eq!(
        drain_next(&mut stream).await.as_deref(),
        Some(b"kept".as_slice())
    );
}

/// The typed sugar (`PublishExt::owned_transaction`) over the same owned kind; the default codec
/// needs a codec feature and the message its `Outgoing` derive, hence the gate.
mod typed {
    use ruststream::codec::{Codec, DefaultCodec};
    use ruststream::memory::MemoryError;
    use ruststream::runtime::PublishExt;
    use ruststream::{Broker, ConnectedBroker, Outgoing};
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, Outgoing, PartialEq, Serialize, Deserialize)]
    struct Order {
        id: u32,
    }

    fn decode_order(payload: &[u8]) -> Order {
        DefaultCodec::default()
            .decode(payload)
            .expect("decoding a committed payload failed")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn typed_publish_round_trips_through_the_default_codec() {
        let broker = MemoryBroker::new();
        let mut subscriber = broker.subscribe("orders");
        let publisher = broker.publisher();

        let mut txn = publisher
            .owned_transaction()
            .await
            .expect("transaction failed");
        txn.message(&Order { id: 7 })
            .to("orders")
            .publish()
            .await
            .expect("typed publish into the transaction failed");

        let mut stream = pin!(subscriber.stream());
        assert_eq!(
            drain_next(&mut stream).await,
            None,
            "buffered typed publish became visible before commit"
        );

        txn.commit().await.expect("commit failed");
        let payload = drain_next(&mut stream)
            .await
            .expect("committed publish missing");
        assert_eq!(decode_order(&payload), Order { id: 7 });
        assert_eq!(drain_next(&mut stream).await, None);
    }

    /// The typed scope forwards the broker's refusal rather than reporting a commit that never
    /// reached the bus.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn typed_commit_against_a_shut_down_bus_errors() {
        let broker = MemoryBroker::new();
        let publisher = broker.publisher();

        let mut txn = publisher
            .owned_transaction()
            .await
            .expect("transaction failed");
        txn.message(&Order { id: 9 })
            .to("orders")
            .publish()
            .await
            .expect("typed publish into the transaction failed");

        let connected = broker.connect().await.expect("connect failed");
        connected.shutdown().await.expect("shutdown failed");

        // Buffering never touched the bus, so the shutdown surfaces at the visibility point.
        assert_eq!(txn.commit().await, Err(MemoryError::ShutDown));
    }
}
