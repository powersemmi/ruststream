---
sidebar_position: 3
title: Local memory broker
description: "LocalMemoryBroker is the in-process bus of the embassy runtime: a queue between the parts of one firmware, with types that are not Send on embassy alone."
---

# Local memory broker

`LocalMemoryBroker` is the in-process bus of the embassy runtime: a queue between the parts of one firmware, with types that are not `Send` on embassy alone.

It lives in `ruststream::memory::local`, comes with the `memory` and `embassy` features, and reads no clock.

## Example

The bus of a device with no heap, and a service mounted on it:

```rust reference="crates/ruststream/tests/doc_device.rs#bus"
```

```rust reference="crates/ruststream/tests/doc_device.rs#service"
```

Both forms of the broker take `MESSAGES`, which has no default.
With `alloc` it is the broker's only number: `LocalMemoryBroker::<4>::new()`.
Without `alloc` the board declares a `static` `LocalMemoryBus<MESSAGES, PAYLOAD, SUBSCRIPTIONS>` and passes it as `LocalMemoryBroker::new(&BUS)`.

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

The [Embedded runtime](../application/embedded-runtime/index.md) page teaches the service, and the [embedded `TestApp`](../application/testing/embedded-app.md) tests it.
