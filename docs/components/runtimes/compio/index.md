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
[Threads](./subscribers/dispatch/threads.md) says which core runs a subscription.

## Enabling it

`tokio` can be enabled beside `compio`; a service that runs on compio alone turns the defaults off:

```toml
ruststream = { version = "0.8", default-features = false, features = ["compio", "memory", "macros", "json"] }
critical-section = { version = "1.1", features = ["std"] }
```

`critical-section` links the lock of the in-process bus, [`LocalMemoryBroker`](./memory/local.md).
The items a service names come from `ruststream::runtime::compio`.
The `asyncapi`, `logging`, `metrics` and `otel` features bring tokio into the build, and the app still runs on compio.
The runner depends on exactly compio 0.20.0-beta.2, and moves to compio 0.20 when it ships.

## Handlers

A handler sleeps with [`time::sleep`](api:ruststream::runtime::compio::time::sleep), which the [test harness](./application/testing.md) moves.

Handler state and the future of a handler body are `Send`: a body that holds an `Rc` across an `.await` does not compile.

## Running

The binary takes the [commands of a tokio service](../../application/cli.md): `run`, `asyncapi gen` and `help`.
`asyncapi gen` needs the `asyncapi` feature, one of those that [bring tokio into the build](#enabling-it).
[Running a compio app](./application/running.md) covers the stop, `run_until`, `start` and a core that fails.

## Logging and testing

The framework reports nothing until the app selects a [logger](../../observability/logging/index.md), as `.logger(TracingLogger)` does above; the `compio` feature includes `TracingLogger`.

[Testing a compio app](./application/testing.md) runs the app on the test's own compio runtime.
