---
sidebar_position: 2
title: Threads
description: "threads(n) gives a subscription n threads of its own, so a handler that computes leaves the app's runtime free for I/O."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Threads

`threads(n)` gives a subscription `n` threads of its own, so a handler that computes leaves the app's runtime free for I/O.

Take it from about ten microseconds of computation per delivery.
On lighter handlers the threads cost more CPU than they save.
On [compio](../../runtimes/compio/subscribers/dispatch/threads.md) `threads(n)` takes cores of the service.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/threads.rs#threads"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/threads.rs#threads"
```

</TabItem>
</Tabs>

At the mount site the setting is [`.threads(n)`](api:ruststream::runtime::SubscriberSettings::threads) or [`.threads_by_key(n)`](api:ruststream::runtime::SubscriberSettings::threads_by_key).
A subscription takes it or [`workers`](./workers.md), not both.

[Diagnostics](./poll-diagnostics.md) find the handlers that need threads.

## What runs on the thread

Each thread runs a current-thread runtime, and the subscription's loop on the app's runtime hands deliveries to the threads in turn.

Decoding, the handler, encoding a reply and settling run on the thread that got the delivery.
So does everything the delivery leaves behind: a timer, a plain `tokio::spawn`, a continuation, the timer of a [`retry_after`](../messages/retry-after.md) copy.

[`MainRuntime`](api:ruststream::runtime::MainRuntime) leads back to the app's runtime.
Take it as a `Ctx<MainRuntime>` parameter, or as [`main_runtime()`](api:ruststream::runtime::Context::main_runtime) on the context of a manual body.
Its [`spawn`](api:ruststream::runtime::MainRuntime::spawn) starts a task there, and [`run`](api:ruststream::runtime::MainRuntime::run) runs one there and returns its output; what they send must be `Send`.

## Keys

`threads(n, by_key)` sends each key to a fixed thread, so a key keeps its order.
A key that carries most deliveries keeps its thread busy while the other threads idle.

## Shutdown

The loop stops reading, and the threads finish what they were handed and wait for what the deliveries left behind.
All of it happens within the app's [`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout).

A plain `tokio::spawn` is not waited for and ends with its thread.
Work that must outlive the subscription goes through `MainRuntime::spawn`.

A thread that panics outside its handler fails the service, and `run` returns an error that names the subscription.

Under [`TestApp`](api:ruststream::testing::TestApp) the threads run as `n` workers on the test's runtime.

## The app's runtime

The dedicated threads and the app runtime's threads share the machine's cores, and Tokio starts one worker per core by default.
A service with `threads(n)` sizes the app's runtime for its I/O.

[`#[ruststream::app]`](api:ruststream::app) takes the runtime arguments of `#[tokio::main]`: `flavor = "current_thread"` or `worker_threads = n`.
A current-thread runtime beside dedicated threads gives the rest of the service the lowest latency.
In the manual form, `main` passes an [`AppRuntime`](api:ruststream::runtime::cli::AppRuntime) to [`run_main_on`](api:ruststream::runtime::cli::run_main_on).

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/threads.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/threads.rs#app"
```

</TabItem>
</Tabs>
