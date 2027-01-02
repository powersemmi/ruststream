---
sidebar_position: 8
title: Retry
description: "The Retry slot is the publisher a copy of a delivery leaves through; out_retry replaces it and to(name) names its destination."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Retry

The [`Retry`](api:ruststream::runtime::Retry) slot is the publisher a copy of a delivery leaves through; [`.out_retry(policy)`](api:ruststream::runtime::RouterWith::out_retry) replaces it and [`.to(name)`](api:ruststream::runtime::RouterWith::to) names its destination.

The runtime publishes a copy of a delivery in two cases: a delayed [`retry_after`](./messages/retry-after.md) on a broker without native delayed redelivery that does not move the deliveries itself, and a delivery sent to its [`dead_letter`](./retry-cap/index.md) destination.
Every registration has a publisher for those copies, paired from the broker's default publish policy.
`.out_retry(policy)` replaces it; it is the `Out` slot `Retry`, so `.codec(..)` and `.transform(..)` follow it as on any [slot](./publishing/out-slots.md).
A copy carries the delivery's own bytes, so no codec encodes it, and its [`PublishTransform`](api:ruststream::runtime::PublishTransform)s read the delivery being retried.
A copy sent back to the subscription carries the `RETRY_COUNT_HEADER`, incremented.
Where the publisher writes no headers at the destination, the copy is the payload alone, and a warning says so when the delivery had headers of its own or a [publish layer](./middleware/publish-layer/index.md) wrote one.
On the in-memory broker the delay is native, so only the dead-letter copy leaves through this slot.
A subscription whose [source](./subscription-source.md) descriptor declares [`AddressedCopies`](api:ruststream::AddressedCopies) reports where it is reached again, and copies go there.
One that declares [`NamedCopies`](api:ruststream::NamedCopies) reads many destinations and addresses none: a wildcard, a filter, a pattern.
On it the mount site names the destination with `.to(name)`, or a transform names one per delivery.
Without either, a router chain does not compile, and a mount in a broker scope refuses to start.
A naming transform names the copies that go back to the subscription; a dead letter keeps the name `dead_letter(..)` declared.
Under a [cap above one attempt](./retry-cap/count-source.md) on a broker that keeps no count, such a transform has to choose names that take headers: a copy sent to any other name leaves without its count, and only a warning says so.
A name given with `.to(name)` is a channel the registration sends to, and the generated document reports it.
A broker that moves a spent delivery itself declares `BrokerMoves`, and `.out_retry(..)` does not compile there.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/settle_retry_destination.rs#mount"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/settle_retry_destination.rs#mount"
```

</TabItem>
</Tabs>

## A subscription that addresses nothing

A descriptor that reads a pattern declares `Copies = NamedCopies`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/settle_retry_destination.rs#filter"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/settle_retry_destination.rs#filter"
```

</TabItem>
</Tabs>

Its mount names where a copy goes; the same registration without `.to(..)` is refused.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/settle_retry_destination.rs#named"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/settle_retry_destination.rs#named"
```

</TabItem>
</Tabs>
