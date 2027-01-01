//! A transaction answers for its names as its publisher does, so a publish in one takes the
//! constant headers only where its destination keeps them.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ruststream::memory::MemoryTransaction;
use ruststream::memory::prelude::*;
use ruststream::{FromFramework, OutgoingFor, PublishMessageError, PublishOutcome};

use super::base_headers::{Tenanted, TenantedPolicy, asked_by, info, keeps, started, tenant_at};
use crate::common::Order;

/// A transaction of a [`Tenanted`] publisher: the same constants and the same answers.
pub(super) struct Staging {
    inner: MemoryTransaction,
    base: Option<HeaderMap>,
    asked: Arc<AtomicUsize>,
}

impl Transaction for Staging {
    type Payload = <MemoryTransaction as Transaction>::Payload;
    type Error = io::Error;
    type Options = <MemoryTransaction as Transaction>::Options;

    async fn send<'msg>(
        &mut self,
        msg: OutgoingFor<'msg, Self::Payload>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, io::Error, Self::Payload> {
        if !keeps(msg.name()) && !msg.headers().is_empty() {
            return Err(PublishMessageError::new(io::Error::other(
                "this name takes no headers",
            )));
        }
        self.inner
            .send(msg, options, by)
            .await
            .map_err(|failed| PublishMessageError::new(io::Error::other(failed.to_string())))
    }

    async fn commit(self) -> Result<(), io::Error> {
        self.inner.commit().await.map_err(io::Error::other)
    }

    async fn abort(self) -> Result<(), io::Error> {
        self.inner.abort().await.map_err(io::Error::other)
    }

    fn base_headers(&self) -> Option<&HeaderMap> {
        self.base.as_ref()
    }

    fn carries_headers(&self, destination: &str) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        keeps(destination)
    }
}

impl OwnedTransactions for Tenanted {
    type Transaction = Staging;

    async fn transaction(&self) -> Result<Staging, io::Error> {
        Ok(Staging {
            inner: self.inner.transaction().await.map_err(io::Error::other)?,
            base: self.base.clone(),
            asked: Arc::clone(&self.asked),
        })
    }
}

#[derive(OutSlot)]
#[publishes(Order)]
struct Ledger;

#[subscriber("base.owned.in")]
async fn owned(order: &Order, Out(ledger): Out<impl OwnedTransactions, Ledger>) -> HandlerOutcome {
    let name = if order.id == 1 {
        "bare.base.owned"
    } else {
        "base.owned"
    };
    let Ok(mut txn) = ledger.transaction().await else {
        return HandlerOutcome::drop();
    };
    if txn.message(order).to(name).publish().await.is_err() || txn.commit().await.is_err() {
        return HandlerOutcome::drop();
    }
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_in_an_owned_transaction_takes_the_constants_only_where_headers_are_kept() {
    let asked = Arc::default();
    let app = RustStream::new(info()).with_broker(MemoryBroker::new(), |b| {
        b.include(owned).out(Ledger, TenantedPolicy::based(&asked))
    });
    let tb = started(app).await;

    let bare = asked_by(&tb, &asked, "base.owned.in", 1).await;
    let kept = asked_by(&tb, &asked, "base.owned.in", 2).await;

    assert_eq!(tenant_at(&tb, "bare.base.owned"), None);
    assert_eq!(tenant_at(&tb, "base.owned").as_deref(), Some("acme"));
    assert_eq!([bare, kept], [1, 1], "asked about destinations");
}
