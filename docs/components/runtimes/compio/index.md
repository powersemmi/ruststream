---
description: "A service on compio runs one single-threaded runtime per core, io_uring on Linux, with the handlers of a tokio service."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Compio runtime

A service on compio runs one single-threaded runtime per core, `io_uring` on Linux, with the handlers of a tokio service.

[`#[ruststream::app(runtime = compio, cores = N)]`](../../application/app-macro.md) turns the builder function into the service's `main`, which starts the cores.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/compio_runtime.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/compio_runtime.rs#app"
```

</TabItem>
</Tabs>

`cores = 4` runs four cores; without `cores` the app runs on every core the process may use.
The manual tab writes that `main` by hand, a call to [`run_main`](api:ruststream::runtime::compio::run_main) with the core count.
[Placement](./subscribers/dispatch/threads.md) says which core runs a subscription.

## Enabling it

`tokio` can be enabled beside `compio`; a service that runs on compio alone turns the defaults off:

```toml
ruststream = { version = "0.8", default-features = false, features = ["compio", "memory", "macros", "json"] }
```

On `compio` alone the in-process bus is `LocalMemoryBroker<N>` from `ruststream::memory::local`, and the items a service names come from `ruststream::runtime::compio`.
The runner depends on exactly compio 0.20.0-beta.2, and moves to compio 0.20 when it ships.

## Handlers

A handler sleeps with [`time::sleep`](api:ruststream::runtime::compio::time::sleep), which the [test harness](./application/testing.md) moves.

Handler state and the future of a handler body are `Send`: a body that holds an `Rc` across an `.await` does not compile.

## Running

The binary takes the [commands of a tokio service](../../application/cli.md): `run`, `asyncapi gen` and `help`.

`SIGINT` or `SIGTERM` ends the run.
[`shutdown_timeout`](api:ruststream::runtime::compio::RustStream::shutdown_timeout) bounds the wait for handlers still running: see [Shutdown](../../application/running/shutdown.md).

A core that fails or panics stops the others, and `run` returns the failure of the lowest core.
A dispatch loop or a worker that panics outside its handler stops the service the way a handler that panics does, and `run` returns an error that names the subscription.

Where a host refuses an `io_uring` ring (a container profile that blocks it, an old kernel, no memory for it), the runtimes use the polling driver.
Off Linux the runtimes use the completion or polling driver of the platform.

[`run_until`](api:ruststream::runtime::compio::RustStream::run_until) ends the run on a future of the caller's.
[`start`](api:ruststream::runtime::compio::RustStream::start) returns a [`RunningApp`](api:ruststream::runtime::compio::RunningApp), whose `health()` is a [`HealthProbe`](api:ruststream::runtime::compio::HealthProbe) a sibling task reads.
`start` runs the app on the current runtime alone, so it refuses a `threads(n)` subscription.

## Logging and testing

The framework reports nothing until the app selects a [logger](../../observability/logging/index.md), as `.logger(TracingLogger)` does above; the `compio` feature includes `TracingLogger`.

[Testing a compio app](./application/testing.md) runs the app on the test's own compio runtime.
