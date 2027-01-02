---
title: Embedded runtime
description: "A device service runs on embassy as one task, with the handlers a server runs, with a heap or without one."
---

# Embedded runtime

A device service runs on embassy as one task, with the handlers a server runs, with a heap or without one.

[The app macro](../../application/app-macro.md) describes the attribute on tokio.
With `runtime = embassy` the builder returns an [`EmbeddedApp`](api:ruststream::runtime::EmbeddedApp), and the attribute adds a task, `app::task`, for the board's `main` to spawn.

## Example

With no heap:

```toml
[dependencies]
ruststream = { version = "0.8", default-features = false, features = ["embassy", "memory", "macros", "postcard", "defmt"] }
```

The service reads sensor readings from the board's bus, reports them in degrees, and updates a display once each report is acknowledged.

```rust reference="crates/ruststream/tests/doc_device.rs#service"
```

The board declares the [bus](./memory/local.md) as a `static`, and the app function receives a broker built over it.

```rust reference="crates/ruststream/tests/doc_device.rs#bus"
```

## What the builder does differently

| What | On a device |
|---|---|
| The app value | `EmbeddedApp::new()` |
| State | `with_state(value)` |
| The builder's parameters | the arguments of `app::task` |
| A router | `Router::local()`, mounted with `merge` |
| Codecs without a heap | `postcard` or `json-core` |
| Codecs with a heap | `json` or `cbor` |

On a device a panic in a handler aborts.
[Workers](./subscribers/dispatch/workers.md), [batches](./subscribers/batches.md) and [retries](./subscribers/messages/retry-after.md) differ too.

## Features

| Feature | What it picks |
|---|---|
| `embassy` | the runner |
| `memory` | the local bus |
| `macros` | the attributes |
| `postcard` or `json-core` | the codec |
| `log` or `defmt` | the logger the app may select |

`tokio`, `json`, `cbor` and `msgpack` turn `alloc`, the heap, on.

## Without a heap

A build [without `alloc`](./without-a-heap.md) allocates nothing at startup or per message.

## More on a device

The [task of a device app](./application/running.md) serves until it is asked to stop.
[Capacities](./capacities.md) says how big each store is.
The [embedded `TestApp`](./application/testing.md) runs the service on the host.
A [logger](../../observability/logging/index.md), `.logger(LogLogger)` or `.logger(DefmtLogger)`, receives the reports once selected.
