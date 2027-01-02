---
sidebar_position: 1
title: Running a device app
description: "A device app runs as one task until its Control is asked to stop, a subscription fails it or every stream ends, and device code reads its health."
---

# Running a device app

A device app runs as one task until device code asks its `Control` to stop, a subscription fails it, or every subscription's stream ends.

[Running a service](../../../application/running/run.md) describes the run on tokio.

## Example

The attribute on a builder named `board` adds `board::task` and `board::CONTROL`:

```rust reference="crates/ruststream/tests/doc_device.rs#running"
```

## Running

`run(&control)` serves until `stop()`, a fail-fast failure or the end of every subscription's stream.
The task the attribute adds runs the app on its `CONTROL`, and hands an error of the run to the [logger](../../../observability/logging/index.md).
The error is a [`RunError`](api:ruststream::runtime::RunError): `Connect`, `Subscribe`, `Startup` or `Failed`.

A subscription's stream can end while the app runs, as after a lost connection: the others go on, the health stays `Running` and `control.stream_ended()` turns `true`.
Once every stream has ended, the app goes through [the order of a stop](#the-order-of-a-stop) by itself: `run` returns `Ok(())` and the health is `Stopped`.
To reconnect after such an end, build the app again and call `run` with a new `Control`.
A `Control` serves one run.
The attribute's task always runs on `CONTROL`, so a firmware that runs the app again calls `run` itself.

## The order of a stop

1. Each subscription finishes the deliveries in hand.
2. Continuations finish.
3. `on_shutdown` runs.
4. The brokers shut down, in reverse order.
5. `after_shutdown` runs.

On tokio `on_shutdown` runs first.

The stop has no time limit: it waits for the handlers and continuations still running.
An `after_startup` hook that fails stops the app through the same order.

## Health

[`Health`](api:ruststream::runtime::Health) is `Starting`, `Running`, `ShuttingDown`, `Stopped` or `Failed`.
`changed(seen)` waits until it differs from `seen`.
`Failed` is final.

Four tasks, the app's included, may wait on one control at once.
One more task wakes the others early to make room.
