---
sidebar_position: 1
title: Capacities
description: "Each capacity of a device service without a heap is named in one place, and a run that exceeds one can lose a message."
---

# Capacities

Each capacity of a device service without a heap is named in one place, and a run that exceeds one can lose a message.

Read this to size a service, or to learn why a publish was refused.

## Example

A mount that keeps two delayed retries waiting:

```rust reference="crates/ruststream/tests/doc_device.rs#retry-mount"
```

A mount that keeps two places for refused publishes:

```rust reference="crates/ruststream/tests/doc_device.rs#refusal"
```

A mount keeps one place by default, and a refused publish that finds none still reports its error but loses its message.
A place is about 700 bytes of the app.

## Every capacity

| What it sizes | Where it is named | Default | Limit |
|---|---|---|---|
| Messages one bus subscription holds | `LocalMemoryBus<MESSAGES, PAYLOAD, SUBSCRIPTIONS>` | none | |
| Payload of a bus message | `PAYLOAD` of the bus | 64 bytes | |
| Subscriptions of the bus | `SUBSCRIPTIONS` of the bus | 8 | |
| Delayed retries waiting at once | `.retry_capacity::<CAP>()` | none: on the local bus `retry_after` comes back at once | above zero; on a batch mount from `N` to 1024 |
| Bytes a worker encodes a reply into | `.encode_capacity::<N>()` | 256 | 256 where the reply publisher keeps the payload (`Take`) |
| Places for the messages of refused publishes | `.refusal_capacity::<N>()` on a mount, or on a publisher used on its own | one for a subscription or an `Out` slot, one in each publish of a publisher | above zero |
| Workers of a subscription | `.pool::<N>()` or `.keyed::<N>()` | 1 | above zero |
| Messages of a batch | `.batch::<N>()` | | 1 to 16 |
| Continuation | fixed | 128 bytes, aligned to 8 | |
| `ctx.after*` registrations of a delivery | fixed | 4 | |
| Payload of a retry or dead-letter copy | fixed | 256 bytes | |
| Headers of a message | `FixedHeaders` | 8 entries, 256 bytes | |

A capacity outside its limit does not build, and the error names it.
A continuation over 128 bytes fails at `cargo build`, not at `cargo check`, with an overflow in `ROOM - size_of::<Work>()` that prints both numbers.

## When a run exceeds one

A reply or a copy that fails to publish is lost unless an [`.error`](../../subscribers/messages/error.md) continuation takes it.

| What happens | Result |
|---|---|
| A publish finds a bus subscription full | the publish returns `LocalMemoryError::Full` with the message, and no subscription of that name receives it |
| A payload is larger than the bus's `PAYLOAD`, and the name has a subscription | the publish returns `LocalMemoryError::PayloadTooLarge` |
| A reply does not fit its buffer | a publish error, `CodecFailure::BufferFull`, which `.error` hears of like any failed reply |
| A delayed retry finds the retry store full | a failed publish, `NoFreeRecordError` |
| A retry or dead-letter copy has a payload over 256 bytes | a failed publish: the copy cannot be kept, delayed or sent at once |
| A refused publish finds every place taken | `.error` receives its error without its message: no bytes and no headers |
