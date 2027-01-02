---
sidebar_position: 1
title: Workers on a device
description: "On a device a mount runs a constant number of workers as futures of the app's one task, with .pool::<N>() or .keyed::<N>()."
---

# Workers on a device

On a device the worker count is a constant, named with `.pool::<N>()` or `.keyed::<N>()`.

[Workers](../../../../subscribers/dispatch/workers.md) describes the setting on tokio.

## Example

A pool handles up to `N` deliveries at once, each on the next free worker:

```rust reference="crates/ruststream/tests/doc_device.rs#pool"
```

Keyed workers pick the worker of a delivery by its `partition_key`:

```rust reference="crates/ruststream/tests/doc_device.rs#keyed"
```

## The differences

The count is above zero.

A delivery without a key takes the workers in turn.
On the local bus every delivery is without a key, so `.keyed` hands them out in turn; a broker that reports a key keeps the deliveries of one key in order.

The workers are futures of the app's one task.
They overlap where a handler awaits.
A handler that computes holds the whole app.

A batch mount handles one batch at a time.

A bus subscription's `MESSAGES` counts the deliveries in hand.
Make it at least `N` plus the deliveries that should wait: see [Capacities](../../capacities.md).
