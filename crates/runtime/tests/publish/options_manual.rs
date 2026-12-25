//! The macro-free counterpart of `publish/options.rs`: a broker's per-message settings
//! defaulted by the publish policy and adjusted by builder steps, driven from hand-written
//! [`Handle`] bodies.
//!
//! The broker is the one in `support/priority_broker.rs`, shared with `publish/options.rs`: it is
//! ordinary trait impls on either path, and so are the steps. A body bounds the entry's wired
//! value with the options type it needs and calls the step on the same builder every publish uses.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::future::ready;

use ruststream::codec::CborCodec;
use ruststream::memory::prelude::*;
use ruststream::testing::TestApp;
use serde::{Deserialize, Serialize};

use crate::priority_broker::{
    PriorityOptions, PriorityPublish, PriorityPublishSteps, PriorityPublisher,
};

/// The input and the record, declaring no name so each call site names one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
struct Order {
    id: u64,
}

impl OutgoingDestination for Order {
    type Form = CallerName;
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

struct Ledger;

impl OutSlot for Ledger {
    const NAME: &'static str = "Ledger";
    type Destination = Reads;
}

impl PublishedThrough<Ledger> for Order {}

// --8<-- [start:body]
/// A body that adjusts a per-message setting names the broker's options type in its bound, and
/// imports that broker's prelude for the step - the stated exception to "a body imports the
/// framework prelude alone".
struct Record;

impl<L> Handle<Order, (), Outs<(L,)>> for Record
where
    L: OutEntry<Ledger, Wire: Publisher<Options = PriorityOptions>>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(L,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let ledger = outs.get(Ledger);
        if ledger
            .message(order)
            .to("options.normal")
            .publish()
            .await
            .is_err()
            || ledger
                .message(order)
                .to("options.urgent")
                .priority(9)
                .publish()
                .await
                .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}
// --8<-- [end:body]

/// What a call leaves alone is what the mount site fixed, and a step wins over it for that one
/// message. Both publishes leave the same slot, in the same body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_mount_site_default_holds_until_a_step_overrides_it() {
    // --8<-- [start:mount]
    let app =
        RustStream::new(AppInfo::new("options", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
            b.include(subscriber("options.in", Record).build())
                .out(Ledger, PriorityPublish::default().priority(3))
        });
    // --8<-- [end:mount]
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 7 })
        .to("options.in")
        .publish()
        .await
        .expect("publish");

    tb.broker::<MemoryBroker>()
        .published::<Order>("options.normal")
        .assert_called_once()
        .with(&Order { id: 7 })
        .with_header("priority", "3");
    tb.broker::<MemoryBroker>()
        .published::<Order>("options.urgent")
        .assert_called_once()
        .with(&Order { id: 7 })
        .with_header("priority", "9");
}

/// The defect this design closes: a step is a position on the builder, not a wrapper around the
/// publisher, so the publish it finishes still encodes with the codec the mount site named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_keeps_the_codec_the_mount_site_named() {
    let app = RustStream::new(AppInfo::new("options-codec", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(subscriber("options.in", Record).build())
                .out(Ledger, PriorityPublish::default().priority(3))
                .codec(CborCodec)
        },
    );
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 7 })
        .to("options.in")
        .publish()
        .await
        .expect("publish");

    // Both messages are CBOR, the slot's codec - the stepped one included.
    tb.out::<Ledger>()
        .assert_called(2)
        .decoded_as::<Order>()
        .with_codec(&CborCodec, &Order { id: 7 });
    tb.broker::<MemoryBroker>()
        .published::<Order>("options.urgent")
        .assert_called_once()
        .with_codec(&CborCodec, &Order { id: 7 })
        .with_header("priority", "9");
}

struct Staged;

impl OutSlot for Staged {
    const NAME: &'static str = "Staged";
    type Destination = Reads;
}

impl PublishedThrough<Staged> for Order {}

/// A transaction opened on the entry publishes through the same builder, so the same step
/// reaches the buffered message.
struct Stage;

impl<S> Handle<Order, (), Outs<(S,)>> for Stage
where
    S: OutEntry<Staged, Wire: TransactionalPublisher<Options = PriorityOptions>>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(S,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let Ok(scope) = outs.get(Staged).begin().await else {
            return Err(HandlerOutcome::retry());
        };
        if scope
            .message(order)
            .to("options.staged")
            .priority(5)
            .publish()
            .await
            .is_err()
        {
            let _ = scope.abort().await;
            return Err(HandlerOutcome::retry());
        }
        if scope.commit().await.is_err() {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_inside_a_transaction_scope_reaches_the_broker() {
    let app = RustStream::new(AppInfo::new("options-txn", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(subscriber("options.txn.in", Stage).build())
                .out(Staged, PriorityPublish::default().priority(3))
        },
    );
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 4 })
        .to("options.txn.in")
        .publish()
        .await
        .expect("publish");

    tb.broker::<MemoryBroker>()
        .published::<Order>("options.staged")
        .assert_called_once()
        .with(&Order { id: 4 })
        .with_header("priority", "5");
    // A transaction scope publishes through the slot's own publisher, so the slot view records
    // the step the buffered message carried.
    tb.out::<Staged>()
        .assert_called_once()
        .with_options(&PriorityOptions {
            priority: Some(5),
            ttl: None,
        });
}

/// The steps are on the builder, so they are there on a bare publisher too - here the one a
/// startup hook is handed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_publisher_takes_the_same_steps() {
    let app = RustStream::new(AppInfo::new("options-startup", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.after_startup(
                PriorityPublish::default().priority(3),
                async move |publisher: PriorityPublisher| {
                    publisher
                        .message(&Order { id: 1 })
                        .to("options.announce")
                        .publish()
                        .await?;
                    publisher
                        .message(&Order { id: 2 })
                        .to("options.announce.urgent")
                        .priority(8)
                        .publish()
                        .await
                },
            )
        },
    );
    let tb = TestApp::start(app).await.expect("harness start");
    tb.settle().await.expect("settle");

    tb.broker::<MemoryBroker>()
        .published::<Order>("options.announce")
        .assert_called_once()
        .with_header("priority", "3");
    tb.broker::<MemoryBroker>()
        .published::<Order>("options.announce.urgent")
        .assert_called_once()
        .with_header("priority", "8");
}

/// The reply of the replying body, declaring no name so the chain names one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
struct Receipt {
    id: u64,
}

impl OutgoingDestination for Receipt {
    type Form = CallerName;
}

impl MessageHeaders for Receipt {
    type Contract = NoHeaders;
}

/// A replying body adjusts nothing: a reply has no call site, so the policy the chain names for
/// the `Reply` position is the whole answer.
struct Acknowledge;

impl Handle<Order, Receipt> for Acknowledge {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Receipt, HandlerOutcome>> {
        ready(Ok(Receipt { id: order.id }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reply_position_takes_the_policy_defaults() {
    // --8<-- [start:reply_mount]
    let app = RustStream::new(AppInfo::new("options-reply", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(
                subscriber("options.reply.in", Acknowledge)
                    .reply()
                    .to("options.reply.out")
                    .build(),
            )
            .out_reply(PriorityPublish::default().priority(4))
        },
    );
    // --8<-- [end:reply_mount]
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 2 })
        .to("options.reply.in")
        .publish()
        .await
        .expect("publish");

    tb.broker::<MemoryBroker>()
        .published::<Receipt>("options.reply.out")
        .assert_called_once()
        .with(&Receipt { id: 2 })
        .with_header("priority", "4");
}

struct Notes;

impl OutSlot for Notes {
    const NAME: &'static str = "Notes";
    type Destination = Reads;
}

impl PublishedThrough<Notes> for Order {}

/// A body that names no step: the publish carries no options, and the policy's own setting is the
/// whole answer.
struct Note;

impl<N> Handle<Order, (), Outs<(N,)>> for Note
where
    N: OutEntry<Notes, Wire: Publisher<Options = PriorityOptions>>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(N,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        if outs
            .get(Notes)
            .message(order)
            .to("options.note.out")
            .publish()
            .await
            .is_err()
        {
            return Err(HandlerOutcome::retry());
        }
        Ok(())
    }
}

/// The broker folds the options into its protocol and the publish log sees only the result, so
/// the slot view is where a test reads back what the call site asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_slot_view_reads_back_the_options_a_publish_carried() {
    let app = RustStream::new(AppInfo::new("options-view", "0.1.0")).with_broker(
        MemoryBroker::new(),
        |b| {
            b.include(subscriber("options.in", Record).build())
                .out(Ledger, PriorityPublish::default().priority(3))
                .include(subscriber("options.note.in", Note).build())
                .out(Notes, PriorityPublish::default().priority(3))
        },
    );
    let tb = TestApp::start(app).await.expect("harness start");

    tb.message(&Order { id: 7 })
        .to("options.in")
        .publish()
        .await
        .expect("publish");
    tb.message(&Order { id: 7 })
        .to("options.note.in")
        .publish()
        .await
        .expect("publish");

    // --8<-- [start:options_assert]
    tb.out::<Ledger>()
        .assert_called(2)
        .with_options(&PriorityOptions {
            priority: Some(9),
            ttl: None,
        });
    tb.out::<Notes>()
        .assert_called_once()
        .assert_options_default();
    // --8<-- [end:options_assert]
}
