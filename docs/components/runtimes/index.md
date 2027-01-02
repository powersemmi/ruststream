---
title: Choosing a runtime
description: "A service runs on tokio, on compio or on embassy, and the app picks its runtime by type."
---

# Runtimes

A service runs on tokio, on compio or on embassy, and the app picks its runtime by type.

| Runtime | Suits | Runs on | Feature | Attribute | In-process bus | Test harness |
|---|---|---|---|---|---|---|
| [tokio](../application/app-macro.md) | servers, the default | a pool of threads | `tokio` | `#[ruststream::app]` | [`MemoryBroker`](../memory/index.md) | [`TestApp`](../application/testing/index.md) |
| [compio](./compio/index.md) | `io_uring` on Linux | one runtime per core | `compio` | `#[ruststream::app(runtime = compio, cores = N)]` | [`LocalMemoryBroker`](./compio/memory/local.md) | [`testing::compio::TestApp`](./compio/application/testing.md) |
| [embassy](./embassy/index.md) | firmware, with or without a heap | one task | `embassy` | `#[ruststream::app(runtime = embassy)]` | [`LocalMemoryBroker`](./embassy/memory/local.md) | [`testing::embedded::TestApp`](./embassy/application/testing.md) |

Take tokio unless you have a reason for another one.
Take compio for a Linux service that wants `io_uring` and a runtime on each core.
Take embassy for a device.

## Example

### Turning one on

A feature of the facade turns each runtime on.

```toml
# A server: tokio is in the default features.
ruststream = "0.8"

# A server with one single-threaded runtime per core, on io_uring where the kernel has it.
ruststream = { version = "0.8", default-features = false, features = ["compio", "memory", "macros", "json"] }
# The in-process bus locks through it.
critical-section = { version = "1.1", features = ["std"] }

# A device with a heap and no operating system: embassy alone, tokio never enters the build.
ruststream = { version = "0.8", default-features = false, features = ["embassy", "macros", "json"] }

# A device with no heap: the build allocates nothing, at startup or per message.
ruststream = { version = "0.8", default-features = false, features = ["embassy", "memory", "macros", "postcard"] }

# A broker crate on tokio, which turns the defaults off.
ruststream = { version = "0.8", default-features = false, features = ["tokio"] }
```
