---
sidebar_position: 3
title: Batches on a device
description: "On a device without a heap a batch handler takes a slice, and the mount names how many messages it holds, from 1 to 16."
---

# Batches on a device

On a device without a heap a batch handler takes a slice, and the mount names how many messages it holds, from 1 to 16.

With a heap the size has no such limit, and a [batch handler](../../../subscribers/batches.md) is written as on a server: `batch(n)`, with a `Vec` in place of `Outcomes`.

The messages deserialize themselves, are decoded by the mount's codec, or are values the subscription already carries.

## Example

```rust reference="crates/ruststream/tests/doc_device.rs#batch"
```

`.batch::<8>()` names the size, and one `HandlerOutcome` settles the whole batch.

## One outcome per message

Return `Outcomes<HandlerOutcome, N>` to settle each message on its own, one entry per message in the order of the slice, with `N` the size the mount names.

```rust reference="crates/ruststream/tests/doc_device.rs#batch-each"
```

An outcome for one element carries its own `.then` and `.error`.
The continuations of the elements run one after another, in the order of the batch.

## Retries and dead letters

`retry_after` and dead letters work for each element, with one outcome for the batch or one per message.

```rust reference="crates/ruststream/tests/doc_device.rs#batch-retry"
```

A batch mount takes `.retry_capacity::<CAP>()`, `.max_attempts(n).dead_letter(..)` and `.out_retry(..)`.
The retry store keeps one record for each element a batch retries at once, so `CAP` is at least `N`.

With an `.error` on the outcome for the whole batch, a second such batch waits until the first has run its closure.
With `retry_after` it waits for the whole delay of the first batch's copies.

## Replies

A handler mounted with `reply` returns `Outcomes<Reply, N>` and publishes one reply for each element, in the order of the slice.

```rust reference="crates/ruststream/tests/doc_device.rs#batch-reply"
```

The batch is acknowledged even when the bus refuses a reply.
That reply and the replies behind it are not sent: the `.error` registered on the context receives them, and without one they are lost.

## Out slots

A batch handler may publish through `Out` slots instead of replying, as a single-message handler does.
A slot encodes a typed value with the codec its mount names, or with the default codec of the build.
