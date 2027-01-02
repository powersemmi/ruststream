---
description: "A device service runs on embassy as one task, with the handlers a server runs, with a heap or without one."
---

# Embedded runtime

A device service runs on embassy as one task, with the handlers a server runs, with a heap or without one.

[`#[ruststream::app(runtime = embassy)]`](../../application/app-macro.md) turns the builder function into an [`EmbeddedApp`](api:ruststream::runtime::EmbeddedApp) and a task, `app::task`, for the board's `main` to spawn.

## Example

The dependency line of a device with no heap:

```toml
[dependencies]
ruststream = { version = "0.8", default-features = false, features = ["embassy", "memory", "macros", "postcard", "defmt"] }
```

The service reads a sensor's readings from the board's bus, reports them in degrees, and updates a display once each report is acknowledged.

```rust reference="crates/ruststream/tests/doc_device.rs#service"
```

The board declares the bus as a `static`, and the app function receives a broker built over it.

```rust reference="crates/ruststream/tests/doc_device.rs#bus"
```

The binary supplies the `critical-section` implementation the bus needs.
On a core without compare-and-swap, such as a Cortex-M0+, the firmware also gives `portable-atomic` its `critical-section` feature.

## Features

| Feature | What it picks |
|---|---|
| `embassy` | the runner |
| `memory` | the local bus |
| `macros` | the attributes |
| `postcard` or `json-core` | the codec |
| `log` or `defmt` | the logger the app may select |

`tokio`, `json`, `cbor` and `msgpack` turn `alloc`, the heap, on.
Cargo features add up, so one crate of the dependency graph that turns `alloc` on turns it on for the whole build.

## Without a heap

A build without `alloc` allocates nothing at startup or per message, and keeps its data in storage of a fixed size.
The service's code differs in these places.

| What the code does | Without `alloc` |
|---|---|
| Sets headers | a `FixedHeaders` map, whose `insert` returns a `Result`; a message borrows it: `.with_headers(&headers)` |
| Names a codec | a [slice codec](../../subscribers/codecs/slice-codecs.md) |
| Registers `ctx.after(..)`, `ctx.after_ack(..)` or `ctx.after_settle(..)` | the call returns a `Result` |
| Reads failures in `.error` | borrowed: `async move \|failures: &Failures\| ..` |
| Reads the state in a hook or a handler | borrowed: `async \|state: &State\| ..` |
| Takes a batch | the mount names its size |

## More on a device

Read [Capacities](./capacities.md) to learn how big something is and where to set it.

Read [Retries](./subscribers/messages/retry-after.md) when a handler asks for a message again later, or runs work after the ack.

Read [Batches](./subscribers/batches.md) when a handler takes several messages at once.

The app selects a logger with `.logger(LogLogger)` or `.logger(DefmtLogger)`, and nothing is reported until it does: see [Logging](../../observability/logging/index.md).

The embedded `TestApp` runs the service on the host: see [Testing an embedded app](./application/testing.md).
