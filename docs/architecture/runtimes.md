---
title: Runtimes
description: "A service is written once and runs on tokio, on compio or on embassy: the handlers are the same, and the app picks its runner."
---

# Runtimes

A service is written once, with the same handlers and the same mount chain, and it runs on one of [three runners](../components/runtimes/index.md): the multi-thread runner on tokio, the runner on compio with one runtime per core, or the one-task runner on embassy for a device.
The facade has a feature for each, `tokio`, `compio` and `embassy`, and they add up: a build can enable `tokio` beside either of the others.

## The app picks the runner

`#[ruststream::app]` builds a `RustStream`, the app of the tokio runner.
`#[ruststream::app(runtime = compio, cores = n)]` builds the compio runner's `RustStream`, which runs on `n` cores, or on every available core without `cores`.
`#[ruststream::app(runtime = embassy)]` builds an `EmbeddedApp`, the app of the embassy runner and one embassy task.
Any other runtime name is a compile error.
The handlers carry no runtime: `#[subscriber]` expands to the same code under each, and the runner states what it asks of a handler where it mounts it.

## What each runner asks of a handler

The tokio runner moves a handler between threads at each `.await`, so the future of a handler body must be `Send`.
A body that holds an `Rc` across an `.await` fails at the `include` that mounts it, and the error names the handler.
The compio runner hands a delivery to a lane on another core, so it asks the same: handler state and the future of a body are `Send`, and a body that holds an `Rc` across an `.await` fails at the `include`.
A broker's connection stays on core 0, where the subscriptions are received.
The embassy runner polls every handler on its one task and asks nothing of the future, so the same body mounts there.
A continuation that runs after the settlement (`and_after`, a context hook) follows the same rule: its future is `Send` when `tokio` or `compio` is on and carries no `Send` when only embassy is, so a device continuation may publish through the local bus.

## One trait for every runner

A broker implements one `Publisher`, one `Settle` and one set of capability traits, and every runner uses them.
Their futures and supertraits ask for `Send` (and `Sync`) when `tokio` or `compio` is on and for nothing when only `embassy` is, so a broker on a device implements the same traits as a broker on a server.
A broker's option steps bound `PublishSink<Options = ..>` and apply on every runner.
A build with `embassy` beside `tokio` or `compio` takes the stricter bound: a broker type that holds an `Rc` does not compile there, and the family's local memory bus shares its state through thread-safe pointers.

## What each runner offers

The tokio runner is for servers, the compio runner for a Linux service that wants `io_uring` and a runtime on each core, and the embassy runner for a device, as [Choosing a runtime](../components/runtimes/index.md) lays out.
An item a runner does not offer is a compile error on it.

When a delayed retry finds the embassy store full, the copy has nowhere to wait.
That is a failed publish like any other, with its own error, "no free record": the handler's `.error` continuation is told, and without one the failure is logged and the copy is lost.
The delivery is settled either way, so the handler never runs again because the store was full.

## The embassy runner without a heap

The embassy runner builds in two forms, and one build holds one of them.
With the `alloc` feature it keeps headers, payloads, continuations and failures on the heap.
Without it the same runner keeps them in storage of a fixed size and allocates nothing, at startup or per message, so a device with no heap runs the framework.
The `tokio`, `json`, `cbor` and `msgpack` features turn `alloc` on, and so does any crate of the dependency graph that asks for it: features add up, and a graph with `alloc` on is the heap form throughout.

A service is written the same way in both forms: `#[subscriber]`, `#[ruststream::app(runtime = embassy)]`, `.then`, `.error`, `Out` slots and typed headers.
What differs is the form of the parts whose size the heap would decide, and [Without a heap](../components/runtimes/embassy/without-a-heap.md) lists them.

The form is chosen by the build, so a handler never branches on it.
A heap type used in the fixed form does not resolve, and a capacity that is exceeded is a compile error that names it.
The component page [Embedded runtime](../components/runtimes/embassy/index.md) shows a whole device service in the fixed form, and [Capacities](../components/runtimes/embassy/capacities.md) lists every capacity it names.

## Testing

`TestApp` runs a [tokio app](../components/application/testing/index.md), `testing::compio::TestApp` a [compio app](../components/runtimes/compio/application/testing.md), and `testing::embedded::TestApp` an [embedded app](../components/runtimes/embassy/application/testing.md) on the host.
