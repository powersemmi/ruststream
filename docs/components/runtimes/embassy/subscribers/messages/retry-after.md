---
sidebar_position: 2
title: Retries on a device
description: "On a device retry_after waits on the board's clock in a store the mount sizes, and a full store loses the copy unless .error takes it."
---

# Retries on a device

On a device `retry_after` waits on the board's clock in a store the mount sizes.

[Delayed retries](../../../../subscribers/messages/retry-after.md) describes them on tokio.

## Example

```rust reference="crates/ruststream/tests/doc_device.rs#retry"
```

`.retry_capacity::<CAP>()` keeps up to `CAP` copies waiting.
On the local bus, a mount without it does not keep the delay: the delivery comes back at once.

A full store is a failed publish, and [`.error`](../../../../subscribers/messages/error.md) receives the copy.
Without `.error` the logger hears of the failure and the copy is lost.
Without `alloc` a payload over 256 bytes cannot be kept, and is a failed publish too.

## Work after the ack

[`and_after`](../../../../subscribers/messages/and-after.md) attaches a continuation to an outcome, and `ctx.after_ack(..)` attaches one to the context.

On embassy alone a continuation carries no `Send`, so it may hold the local bus's publisher or an `Rc`.
The app's one task polls it.
Without `alloc` it lives in a room of 128 bytes, and a [capture past the room](../../capacities.md) does not compile.
Without `alloc` `ctx.after_ack(..)` returns a `Result`.
A delivery holds four registrations, and one more is refused: that work never runs.
The handler decides what a refusal means.
