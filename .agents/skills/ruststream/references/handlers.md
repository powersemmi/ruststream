# Handlers: outcomes, settings, extractors

What a handler receives, how it settles, and the settings a mount site fills in. Component pages: [Subscribers](https://powersemmi.github.io/ruststream/latest/components/subscribers/), [Messages](https://powersemmi.github.io/ruststream/latest/components/subscribers/messages/), [Context and extractors](https://powersemmi.github.io/ruststream/latest/components/subscribers/context/), [Dispatch](https://powersemmi.github.io/ruststream/latest/components/subscribers/dispatch/).

## Contents

- Handler outcomes
- Post-settle work (`and_after`)
- Settings the mount site fills in
- Raw payloads
- Broker context fields (`Ctx<K>`)
- Typed headers (`Headers<T>`)
- Context (optional explicit parameter)

## Handler outcomes

Every settlement is one of four constructors: a handler then reads the same whether it acks or
nacks, and every outcome chains into `and_after`.

```rust
HandlerOutcome::ack()                 // ack
HandlerOutcome::retry()               // nack, requeue
HandlerOutcome::drop()                // nack, no requeue
HandlerOutcome::retry_after(delay)    // nack with a delay - not ready yet, do not spin

// `()` always acks; `Result<(), E>` acks on Ok. An outcome in Err settles by itself
// (`map_err(|_| HandlerOutcome::retry_after(delay))?`); any other error drops.
async fn handle(order: &Order) -> Result<(), MyError> { Ok(()) }
```

The broker status inside is not a public enum: read an outcome with the predicates `is_ack()`,
`is_retry()`, `is_drop()` and `retry_delay()`. On a broker without native delayed redelivery the
runtime honours `retry_after` by publishing a copy after the delay; on a `BrokerMoves` subscription
the delivery comes back at once instead, with a warning in the log. Every registration whose copies
the runtime publishes already has a publisher for them, from the broker's default publish policy;
`.out_retry(policy)` (`.out(Retry, policy)` spelled out) replaces it. The position is an `Out`
slot, so `.codec(..)` and `.transform(..)` after it apply to the copy - which carries the delivery's
own bytes, so nothing re-encodes it.

A panic in a batch handler is settled by `on_failure(panic = ..)` for the whole batch. `drop` and
`skip` settle every message for good, `retry` and `retry_after` bring every message back. Beside
`retry`, declare `max_retries` or use `retry_after`, or a batch that always panics comes back at
once. A body answers for one message with `Vec<HandlerOutcome>`; a vector of the wrong length is a
panic.

A registration caps its retries at the mount site, right after `include` and before
`out_retry(..)`: `b.include(reconcile).max_retries(4).dead_letter("orders.dead")`.
Where the subscription's descriptor addresses no copies (a wildcard, an MQTT filter, a pattern),
`.out_retry(policy).to(name)` names where they go, or a transform on the position names one per
delivery; a registration that names neither is a compile error on a `Router` chain and refuses to
start on a scope. Each step is declared once. Below the cap a copy goes back to the subscription; at the cap it goes to
the dead-letter destination, or the delivery is rejected where none is named. A destination
declared without a cap takes over every copy. The count is the broker's own where the transport
keeps one (`IncomingMessage::redelivery_count`) and the framework's `x-ruststream-retry-count`
header otherwise, never both (the header alone in a mode whose `CountsDeliveries::uncounted`
says it keeps no count), and an immediate `retry()` obeys the same cap. A broker with native
delayed redelivery gets the delay only while a retry is left: the count is read first, and a delivery
with none is carried away instead of coming back - on a transport that counts its own deliveries and
on one whose crate honours the delay by publishing a copy that carries the header. The generated
`AsyncAPI` document reports the dead-letter destination as a channel the registration publishes
to.

`max_retries(n)` counts the retries on top of the first attempt, and with neither step a message
is retried without a limit. `max_retries(0)`, a lone `dead_letter(..)` and both together allow no
retry: a message ends at its first `retry()` or `retry_after(..)` on every broker, no retry copy
exists, and the service starts on any subscription. An optional number from the configuration is
`.dead_letter(..).max_retries(retries.unwrap_or(0))`. Where the types at the mount site say nothing
counts, `max_retries(..)` does not compile at any number: use the dead letter alone, or
`HandlerOutcome::drop()`.

A cap above zero needs a source of the count. Either the broker counts the deliveries of the
subscription and the subscription declares it, or the retry copy carries the count in a header that
the subscription reads back. A broker that moves a spent delivery itself needs neither. Where the
types at the mount site say that nothing counts, the registration does not compile. Where only a
destination name or a subscription mode says so, the service refuses to start, and the error names
the remedy: the broker crate's own where its mode says why it keeps no count, one of these
otherwise. The remedies:

- name a publisher that writes headers with `.out_retry(policy)` after the declaration, or remove
  the `.out_retry(..)` that names one without them;
- subscribe in a mode in which the broker counts the deliveries itself, if there is one;
- on a subscription that reads the payload alone, read it in a format with headers, if the broker
  offers one (no publisher helps there);
- declare `max_retries(0)`, or remove `.max_retries(..)`.

A function generic over its descriptor that declares a cap or a dead letter states the `Copies` the
descriptor declares in its bounds: `S: SubscriptionSource<C, Copies = AddressedCopies>` where the
retry header counts, `S: SubscriptionSource<C, Copies = Counted<AddressedCopies>> +
CountsDeliveries<C>` where the broker counts, as the in-memory broker does. `C` is the broker's
connected type. A retry copy sent where no headers are written is the payload alone, and on a
broker that keeps no count, a naming transform under a cap above one has to choose names that take
headers; a copy sent elsewhere loses its count and only a warning says so.

## Post-settle work (`and_after`)

`and_after` attaches a continuation that runs **after** the message is settled and returns the
`HandlerOutcome` it was called on (so the handler's return type stays `HandlerOutcome`, or
`Vec<HandlerOutcome>` on a batch). Use it for a side effect that must not gate the settlement
decision or affect redelivery: a notification, slow follow-up work, a cache warm-up.

```rust
use ruststream::prelude::*;

#[subscriber("orders")]
async fn handle(order: &Order) -> HandlerOutcome {
    let id = order.id;
    HandlerOutcome::ack().and_after(async move {
        tracing::info!(id, "acked; notifying downstream");
    })
}

// per element on a batch: the continuation rides with its own message
#[subscriber("orders")]
async fn handle_batch(orders: &[Order]) -> Vec<HandlerOutcome> {
    orders
        .iter()
        .map(|order| {
            if order.id == 0 {
                HandlerOutcome::retry() // a plain outcome, no continuation
            } else {
                let id = order.id;
                HandlerOutcome::ack().and_after(async move { follow_up(id).await })
            }
        })
        .collect()
}
```

It chains off any outcome, `drop().and_after(..)` included. The continuation is **at-most-once**:
the message is already settled when it runs, so a panic or a crash never redelivers it. Work whose
loss must redeliver the message does not go here - settle by outcome and let the broker retry.
Graceful shutdown drains continuations still in flight. A continuation runs where the delivery ran:
on a `threads(n)` subscription, on the delivery's thread. The continuation's future is `Send` with
the tokio runtime on; with the embedded runtime alone it carries no `Send` and may hold the local
bus's publisher or an `Rc`. Without `alloc` it lives in a room of 128 bytes and a larger capture
does not compile (see [embedded.md](embedded.md)).

## A failed runtime publish (`.error`)

The runtime publishes the delayed `retry_after` copy, the copy for a declared dead letter and the
reply of `out_reply`. When such a publish fails, `.error(async move |failures: Failures| ..)` on the
returned `HandlerOutcome` (or `ctx.after(outcome).error(..)` from the context) learns of it: each
`Failed` of `failures` has `error()`, the cause, and `message()`, the very message that did not go
out (bytes and headers), which another `Out` republishes as it is. `error()` is the publisher's own
error when the publisher failed, so downcasting it to the broker's error type tells a transient
failure from a permanent one; a reply that failed to encode never reaches the publisher and carries
the encode error (such as the codec's `CodecError`), and on the embedded runtime a delayed retry
copy whose store of copies is full carries `NoFreeRecordError`.
On a `BrokerMoves` subscription the runtime publishes no retry or dead-letter copy, so no copy's
failure reaches `.error`; a warning names the subscription. A failed reply still reaches `.error`
there. The handler never runs again
because of it, and a failed reply is acknowledged. A `.then` chained beside it
(`and_after(..).error(..)` on the outcome, `.then(..).error(..)` or `.error(..).then(..)` on the
context) runs only when the publish succeeded. Without `.error` the failure is logged with the
subscription, the destination, the message type and the error, and the copy is not published again. The closure is
one-shot. A single `HandlerOutcome` for a batch runs it once, with every failed element in
`failures`; its `and_after` runs once when at least one copy was published.

```rust
use ruststream::prelude::*;

#[subscriber("payments")]
async fn reconcile(payment: &Payment) -> HandlerOutcome {
    let id = payment.id;
    HandlerOutcome::retry_after(std::time::Duration::from_secs(5)).error(async move |failures: Failures| {
        for failed in failures {
            tracing::error!(id, error = %failed.error(), destination = failed.message().destination(), "the retry publish failed");
        }
    })
}
```

## Settings the mount site fills in

A `#[subscriber]` with no source in the attribute leaves the name to the mount; the definition
value carries a builder for the declarative settings, applied before `include` takes it.

```rust
use std::time::Duration;

// FailurePolicies and FailurePolicy ride the prelude; no second import
use ruststream::memory::prelude::*;

#[subscriber]
async fn bill(order: &Order) -> HandlerOutcome {
    HandlerOutcome::ack()
}

// the chain a `with_broker` closure returns (`|b| ..`):
b.include(
    bill.name("orders")
        .workers(4)
        .on_failure(FailurePolicies::default().with_decode(FailurePolicy::Skip)),
)

// a batch body: `batch(n)` is the batch size, the one batch parameter the framework carries, and it
// is mandatory - a batch handler mounted without it does not compile. The size goes to the broker,
// which builds its batches to it; the body sees exactly what the broker delivered. It applies to
// every batch shape and composes with a start position
b.include(settle.name("orders").batch(64))
b.include(
    drain
        .name("orders")
        .batch(128)
        .start_at(MemoryPosition::start()),
)

// a broker's own batching options ride its subscription source, after the core's size:
// b.include(settle.name("orders").batch(6).block(Duration::from_secs(5)))

// where the subscription opens, on a broker with a replayable log (Seekable)
b.include(audit.name("orders").start_at(MemoryPosition::start()))
```

`workers(n)`, `threads(n)`, `on_failure(..)` and `start_at(..)` can also be written as attribute
clauses (`#[subscriber("orders", workers(16, by_key))]`, `#[subscriber("images", threads(8))]`,
`#[subscriber("orders", on_failure(decode = retry))]`,
`#[subscriber("audit", start_at(MemoryPosition::start()))]`); those five (`reply` is the fifth)
are the only clauses, and `batch(n)` is mount-site only. `workers(n)` is concurrency for I/O on
the app's runtime; a handler that computes takes `threads(n)` (or `threads(n, by_key)`): `n`
dedicated threads of the subscription's own, each a current-thread runtime, where the handler
runs from the first poll to the end. The two fill one position, so a subscription names one.
What a `threads(n)` delivery leaves behind (a `tokio::spawn`, an `and_after` continuation, an
`after(..)` hook, a `retry_after` timer) stays on its thread; work goes to the app's runtime only
through `main.spawn(fut)` or `main.run(fut).await` on `Ctx(main): Ctx<MainRuntime>` (or
`ctx.main_runtime()`). A service with
`threads(n)` sizes the app's runtime for its I/O: `#[ruststream::app(flavor = "current_thread")]`
or `#[ruststream::app(worker_threads = 2)]`. The `poll-diagnostics` feature finds the handlers
that belong on `threads(n)`: every subscription samples its handler's time in `poll` and warns
when the average crosses the threshold; `.poll_diagnostics(PollDiagnostics::new().threshold(..))`
on `RustStream`, before `with_broker`, tunes it, and `metrics.observe_poll_diagnostics(&d)` or
`otel.observe_poll_diagnostics(&d)` exports it. `start_at` forces the position on
every startup and takes a value of the broker's own position type; without it the subscription
opens at the broker's default. A conditional default (apply only when no stored cursor exists for
the group) belongs on the broker's own subscription descriptor.

Seeking needs a log to seek in. `MemoryBroker::new()` keeps nothing, so the two forms are different
types: `MemoryBroker::retaining(Retention::Messages(64))` is the one whose subscriptions
are `Seekable`, and a `start_at(..)` or a `SeekHandle` read only compiles against it. A handler
repositions its own subscription through the broker's context keys
(`Ctx(seeker): Ctx<SeekHandle>`, then `seeker.seek(MemoryPosition::sequence(3))`); a position the
retention bound already evicted reports `MemoryError::PositionEvicted`.

## Raw payloads

When the payload is not a serialized value at all (a binary frame, a foreign wire format you parse
yourself), the payload type deserializes itself and the codec stays out of the path. The mnemonic
is in the trait names: `Deserialize` means the framework's codec builds the value, `Deserialized`
means the type builds itself. A scope codec does not apply, and this is the one subscriber form
available with no codec feature enabled at all. A bare `&[u8]` parameter is a compile error naming
the derive.

```rust
#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

#[subscriber("frames")]
async fn ingest(frame: &Frame<'_>) -> HandlerOutcome {
    parse(frame.0);
    HandlerOutcome::ack()
}

// the form rule does not change with the lane - `&[Frame<'_>]` is the batch, the spelling
// comes with the derive, and the elements are borrowed from the batch's own messages for
// the duration of the call, so nothing is copied
#[subscriber("frames")]
async fn ingest_batch(frames: &[Frame<'_>]) -> HandlerOutcome {
    HandlerOutcome::ack()
}
```

`on_failure(decode = ..)` applies here too: a constructor that validates (a flatbuffers root, a
length check) returns `Err` from `from_payload` and that policy settles the delivery, the same rung
a codec decode failure lands on. Extractors, `&mut Context`, `workers(..)`,
`on_failure(panic = ..)`, the injected `Out` parameters and a reply work unchanged on both
shapes: a batch of frames takes `Out` slots and returns one reply per frame like a decoded batch.

There is one `reply("dest")` clause, and the reply *type* picks the wire: a `serde::Serialize`
reply encodes through the reply codec, a `#[derive(Serialized)]` newtype meets no codec. The
two lanes are independent, so raw in / encoded out and decoded in / raw out (the gateway shape)
both compile. A `Vec<u8>` reply encodes like any `Serialize` value, and a byte reply is a single
reply: a batch's replies always go through the reply codec.

```rust
#[derive(Outgoing, Serialized)]
struct Export(Vec<u8>);

#[subscriber("relay-in", reply("relay-out"))]
async fn relay(frame: &Frame<'_>) -> Export {
    Export(frame.0.to_vec())
}
```

A `Serialized` reply names its publish policy at the include site the same way an encoded one does
(`b.include(relay).out_reply(Publish)`, or nothing for the broker's default); what it does not take
is the wiring steps after it, since its bytes leave with no codec and no transform stack. The
publish layers of the app and the router run over it.

A binary protocol (Protobuf, Cap'n Proto, FlatBuffers) is not a codec: the generated message *is*
its encoding, so it rides the same lanes and the model type stays visible at the mount site, in a
slot's dictionary and in the document. Three derives and one attribute put a whole schema there,
and a generator writes them for you (`prost_build`'s `message_attribute`):

```rust
#[derive(Clone, PartialEq, prost::Message, Outgoing, Serialized, Deserialized)]
#[outgoing(name = "orders")]
#[wire(prost)]
struct Order {
    #[prost(uint64, tag = "1")]
    id: u64,
}
```

`#[wire(prost)]` is shorthand for one generator's pair of functions; the general form names them,
`#[wire(encode = <path>, decode = <path>)]`, where `encode` is a `fn(&Self, &mut BytesMut)` and
`decode` a `fn(&[u8]) -> Result<Self, E>`. Neither lane resolves a codec, so such a service
compiles with no codec feature at all. For a custom serialization format you want *typed* handlers
for, implement `Codec` instead and keep the typed path.

## Several message types on one subscription

A subscription that carries more than one message type takes an enum deriving `InMessages`, one
model per variant, as the handler's input. Each variant decodes through its own model's path (the
codec for a `serde` model, `Deserialized` for a Protobuf one), and the generated document lists
one message per variant with its own name, description and content type. The rule that picks the
variant is a header the producer sets, declared on the enum and valued on each variant; the
chosen variant decodes once, and the document carries the header with its `const` value in each
message's headers schema. Every model derives `MessageInfo`; the set itself does not.

```rust
#[derive(InMessages)]
#[in_messages(header = "event")]
enum OrderEvent {
    #[in_messages(value = "created")]
    Created(OrderCreated),
    #[in_messages(value = "cancelled")]
    Cancelled(OrderCancelled),
}

#[subscriber("orders")]
async fn on_event(event: &OrderEvent) -> HandlerOutcome {
    match event {
        OrderEvent::Created(created) => { /* .. */ }
        OrderEvent::Cancelled(cancelled) => { /* .. */ }
    }
    HandlerOutcome::ack()
}
```

A rule a header cannot state (a schema id, a field of the payload) is a function:
`#[in_messages(discriminate = path)]` names a `fn(&impl IncomingMessage) -> Option<OrderEventKind>`
over the generated kind enum, and `None` is a decode failure naming the set. A rule only the
decode codec can answer (a registry codec that knows which record a schema id stands for) is the
codec's frame: `#[in_messages(by_codec)]` decodes the first model the codec's `FrameNames<Model>`
impl says the frame names; a set mounted under a codec that implements none is a compile error at
the mount site naming the set, the codec and the model. A set takes its decode codec as a
parameter, so a bound of your own writes `T: InMessages<DecodeCodec>`. A broker crate may ship
the codec for its own format. With no rule the
variants are tried in their order and the first that decodes wins; that is exact only as far as
the formats are strict (a Protobuf reader skips unknown fields), so order the strictest model
first or name a rule. A missing header, an unknown value and a payload no variant decodes are
decode failures, settled by `on_failure(decode = ..)` like any other. Do not reach for
`#[serde(tag = "..")]` or `#[serde(untagged)]` for this: they work for `serde` formats only and
the document shows one message for the enum.

## Broker context fields (`Ctx<K>`)

`Ctx<K>` injects one field of the broker's per-delivery context, the way `State<T>` injects a
state component. The key `K` is a broker-provided `ContextField` type; a handler using only `Ctx`
extractors needs no `&mut Context` parameter at all.

```rust
use ruststream_rdkafka::prelude::*; // the context keys ride the broker's prelude too

#[subscriber("orders")]
async fn handle(order: &Order, Ctx(partition): Ctx<Partition>) -> HandlerOutcome {
    tracing::info!(partition, "delivery");
    HandlerOutcome::ack()
}
```

## Typed headers (`Headers<T>`)

`Headers<T>` parses the delivery headers into a flat contract struct before the body runs; a
missing or unparsable header settles the delivery by `on_failure(decode = ..)` (drop by default).
On a batch the batch pairs each element with its contract: take `&[Message<H, T>]` and read
`element.headers`. The untyped `name -> bytes` map itself is `HeaderMap` (`ctx.headers()`), and
`Headers` is only the extractor.

```rust
use ruststream::prelude::*;

#[subscriber("chunks")]
async fn convert(chunk: &Chunk, Headers(meta): Headers<ChunkMeta>) -> HandlerOutcome {
    tracing::info!(meta.task_id, "converting");
    HandlerOutcome::ack()
}
```

## Context (optional explicit parameter)

When you need the raw delivery objects, take `ctx: &mut Context<'_, C, S>` as the second parameter,
right after the payload (`C` = broker context type, `S` = application state):

- `ctx.name()` - the subject/channel the message arrived on.
- `ctx.headers()` / `ctx.headers_mut()` - the working copy of the message headers (`HeaderMap`).
- `ctx.state()` - the shared application state built by `on_startup`.
- `ctx.context(KEY)` - one broker field by compile-time key, the `Ctx<K>` extractor's other half.
- `ctx.set(KEY, value)` - a per-delivery scratch value, for middleware.
- `ctx.after(outcome).then(fut)`, `ctx.after_ack(fut)`, `ctx.after_settle(fut)` - a post-settle
  hook selected by how the delivery settles.

State is typed (`State<T>` / `ctx.state()`), and publishing goes through a `reply` clause or an
`Out` parameter.

On a batch handler `C` is the broker's *subscription-scoped* context, not its per-delivery one:
name it (`ctx: &mut Context<'_, MemoryBatchContext>`) to read what the whole subscription shares -
a seek handle, say - which the runtime builds once per batch. A position or a header belongs to
one delivery, so it rides the batch's elements (`&[Message<H, T>]`) instead, and a batch body
naming the per-delivery context type does not compile.
