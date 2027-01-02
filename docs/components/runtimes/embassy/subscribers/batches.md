---
sidebar_position: 3
title: Batches on a device
description: "On a device without a heap a batch handler takes a slice, and the mount names how many messages it holds, from 1 to 16."
---

# Batches on a device

On a device without a heap a batch handler takes a slice, and the mount names how many messages it holds, from 1 to 16.

[Batches](../../../subscribers/batches.md) describes them on tokio, and a device with a heap writes them the same way.

## Example

```rust reference="crates/ruststream/tests/doc_device.rs#batch"
```

`.batch::<8>()` names the size, and one `HandlerOutcome` settles the whole batch.

## One outcome per message

Return `Outcomes<HandlerOutcome, N>`, one entry per message in the order of the slice, with `N` the size of the mount.

```rust reference="crates/ruststream/tests/doc_device.rs#batch-each"
```

Each element carries its own `.then` and `.error`, and their continuations run one after another.

## Retries and dead letters

`retry_after` and dead letters work for each element.

```rust reference="crates/ruststream/tests/doc_device.rs#batch-retry"
```

The retry store keeps one record for each element retried at once, so `.retry_capacity::<CAP>()` is at least `N`.

An `.error` on the outcome for the whole batch holds back a second such batch until the closure has run.
With `retry_after` it waits for the whole delay of the first batch's copies.

## Replies

A handler mounted with `reply` returns `Outcomes<Reply, N>` and publishes one reply for each element.

```rust reference="crates/ruststream/tests/doc_device.rs#batch-reply"
```

The batch is acknowledged even when the bus refuses a reply.
That reply and those behind it are not sent: the `.error` registered on the context receives them, and without one they are lost.

## Out slots

A batch handler may publish through `Out` slots, as a single-message handler does.
