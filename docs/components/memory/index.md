---
title: Memory broker
description: "MemoryBroker is a complete broker inside the service's process, and the reference implementation of the broker contract."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Memory broker

[`MemoryBroker`](api:ruststream::memory::MemoryBroker) is a complete broker inside the service's process, and the reference implementation of the broker contract.

It needs no server, and suits a queue within one process, a prototype or local development.
On [compio](../runtimes/compio/memory/local.md) and [embassy](../runtimes/embassy/memory/local.md) the in-process bus is the local memory broker.

## Example

```toml
ruststream = { version = "0.8", features = ["macros", "memory", "json"] }
```

Two subscriptions to `orders` each receive the order, and one of them replies over the same bus.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/memory_broker.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/memory_broker.rs#app"
```

</TabItem>
</Tabs>

A mount site imports [`ruststream::memory::prelude`](api:ruststream::memory::prelude); a handler body keeps `ruststream::prelude::*`.

## What a service sees

A subscription reads messages published to its exact name from the moment it opens, and [`MemoryPattern`](./patterns.md) reads every name a pattern matches.
Every subscription of a name receives every message.
Nothing is kept for a later one, unless the broker is built with [`retaining`](./retention.md).

A retry, or a delivery left without a settlement, comes back to the same subscriber.
So does a [`retry_after`](../subscribers/messages/retry-after.md) delivery after its delay, and the [attempt cap](../subscribers/retry-cap/index.md) counts these redeliveries.

Clones of `MemoryBroker` share one bus and one shutdown.

## Shutdown

After shutdown a publish, a commit, a request or a retry returns an error, and a delayed redelivery that comes due is dropped.
Each open subscription hands out what is queued, then its stream ends.

Services that share a bus share its shutdown: stopping one ends the subscriptions of the others.
Under [`SubscriptionEnd::FailFast`](../application/running/health.md#a-subscription-that-stops) it stops them.

## Capabilities

- [Requests](../subscribers/publishing/publishers/request-reply/index.md): `Request` waits ten seconds, or as long as `Request.timeout(..)` says.
- [Batches](../subscribers/batches.md): the first delivery plus what is already buffered, up to the registration's size.
- [Transactions](../subscribers/publishing/publishers/transactional-publisher.md), also [owned](../subscribers/publishing/publishers/owned-transactions.md): a commit delivers in publish order, an abort discards.
- Partition keys: read from the `partition-key` header.
- Replay: a [retaining](./retention.md) broker opens at a [start position](../subscribers/replay/start-at.md) and [seeks](../subscribers/replay/seek.md).

[`TestApp`](../application/testing/index.md) runs an application on this broker as on a networked one.
