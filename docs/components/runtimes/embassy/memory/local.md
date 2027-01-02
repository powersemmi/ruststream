---
sidebar_position: 3
title: Local memory broker
description: "LocalMemoryBroker is the in-process bus of a device: a queue between the parts of one firmware, sized when the board declares it."
---

# Local memory broker

`LocalMemoryBroker` is the in-process bus of a device: a queue between the parts of one firmware.

[The memory broker](../../../memory/index.md) is the bus of a server.

## Example

The board declares the bus as a `static`:

```rust reference="crates/ruststream/tests/doc_device.rs#bus"
```

A service mounted on it:

```rust reference="crates/ruststream/tests/doc_device.rs#service"
```

## The differences

The bus lives in `ruststream::memory::local`, comes with the `memory` and `embassy` features, and reads no clock.

Without `alloc` the board declares a `static` `LocalMemoryBus<MESSAGES, PAYLOAD, SUBSCRIPTIONS>` and passes it as `LocalMemoryBroker::new(&BUS)`.
With `alloc` the broker takes `MESSAGES` alone: `LocalMemoryBroker::<4>::new()`.

| Number | Meaning | Default without `alloc` |
|---|---|---|
| `MESSAGES` | messages one subscription holds, waiting or in hand | none |
| `PAYLOAD` | largest payload, in bytes | 64 |
| `SUBSCRIPTIONS` | subscriptions open at once | 8 |

A publish to a full subscription fails with `LocalMemoryError::Full` and reaches no subscription.
A larger payload is refused with `PayloadTooLarge`, and a subscription too many with `NoFreeSubscription`.

A subscription receives what is published after it opened, and a bus that was shut down returns an error.

The binary supplies the `critical-section` implementation.
On a core without compare-and-swap, such as a Cortex-M0+, it also gives `portable-atomic` its `critical-section` feature.
