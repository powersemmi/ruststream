---
sidebar_position: 1
title: Running a compio app
description: "On compio run takes the cores, run_until ends on a future of yours or a signal, and start runs the app on the current runtime."
---

# Running a compio app

On compio the app runs on cores, each with a runtime of its own, and `run` takes them.

[Running a service](../../../application/running/run.md) describes the run on tokio.

## Example

A `main` that ends the run with a future of its own:

{/* single-form: the call is the same with and without the macros */}
```rust reference="crates/ruststream/examples/compio_running.rs#run_until"
```

A service started on the current compio runtime:

{/* single-form: the call is the same with and without the macros */}
```rust reference="crates/ruststream/examples/compio_running.rs#start"
```

## The differences

[`run(cores)`](api:ruststream::runtime::compio::RustStream::run) ends on `SIGINT` or `SIGTERM`.
[`run_until(cores, future)`](api:ruststream::runtime::compio::RustStream::run_until) ends when the future resolves, and on those signals too.
`Cores::without_signals()` leaves the signals to the process.

[`Cores::new(n)`](api:ruststream::runtime::compio::Cores) runs `n` cores, and `Cores::available()` one per core the process may use.
Each core is pinned to a CPU, and `unpinned()` leaves the threads to the operating system.

[`start`](api:ruststream::runtime::compio::RustStream::start) uses the current runtime alone, so it refuses a `threads(n)` mount.
It installs no signal handlers.
Its [`RunningApp`](api:ruststream::runtime::compio::RunningApp) hands out the [health](../../../application/running/health.md), and `shutdown` stops it.

## The order of a stop

1. `on_shutdown` runs.
2. The subscriptions stop, and the running handlers finish.
3. Continuations finish.
4. The brokers shut down, in reverse order.
5. `after_shutdown` runs.

[`shutdown_timeout`](api:ruststream::runtime::compio::RustStream::shutdown_timeout) bounds the wait for handlers and, again, the wait for continuations.

## A core that fails

A core that fails stops the others, and `run` returns the failure of the lowest one.
A panic on core 0 reaches the caller as a panic.

## Without io_uring

A host that refuses an `io_uring` ring (a blocking container profile, an old kernel, no memory) runs on the polling driver.
`RUSTSTREAM_COMPIO_REQUIRE_IO_URING=1` turns that fallback into a startup error.
Off Linux the runtimes use the completion or polling driver of the platform.
