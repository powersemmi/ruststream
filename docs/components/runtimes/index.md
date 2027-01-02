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
