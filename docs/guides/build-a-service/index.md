---
title: Build a service, step by step
description: "Eleven chapters grow one service, a small shop, from its first subscriber to a networked broker; a twelfth builds a device service on the embassy runtime."
---

# Build a service, step by step

Eleven chapters grow one RustStream service, a small shop, from its first subscriber to a networked broker.
A twelfth chapter builds a small device service on the embassy runtime and tests it on the host.

The shop takes an order, charges it, ships it and tells the customer.
Each step is a subscriber, and the steps talk to each other through topics.
The shop runs on the in-memory broker, so every chapter runs with nothing to install.
Each chapter adds the components it needs and links to their pages in [Components](../../components/index.md).
Every code block has two tabs: `Macros` with the attributes and derives, `Manual` with the same code written by hand.

```mermaid
flowchart TD
  http([HTTP storefront]) -->|outbox| placed[orders.placed]
  placed --> audit[audit]
  placed --> accept[accept]
  accept -->|reply| requested[payments.requested]
  accept -->|slot| notices[notices]
  requested --> charge[charge]
  charge -->|reply| settled[payments.settled]
  charge -.->|after five attempts| dead[payments.dead]
  settled --> pack[pack]
  pack -->|reply| packed[shipping.packed]
  packed --> dispatch[dispatch]
  dispatch -->|slot| notices
  notices --> send[send]
```

The finished shop lives in [`examples/guide`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/guide) in the repository, and its manual twin in [`examples/manual/guide`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/manual/guide).
CI builds both and runs their tests on every change.
Each side of the shop is a module: `orders.rs`, `payments.rs`, `shipping.rs` and `notifications.rs`.
`state.rs` holds what the subscribers share, `observability.rs` a middleware of the shop's own, and `service.rs` assembles the app.
`main.rs` is the command-line entry point, and `http.rs` runs the same shop beside an HTTP server.

## Dependencies

The shop needs these dependencies, in both forms of the code.
The `JsonSchema` derive of the messages needs `schemars`.

```toml title="Cargo.toml"
[dependencies]
ruststream = { version = "0.8", features = ["macros", "memory", "json", "cbor", "asyncapi"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt", "sync", "time"] }
tracing = "0.1"
```
