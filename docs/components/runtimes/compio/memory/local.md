---
sidebar_position: 3
title: Local memory broker on compio
sidebar_label: Local memory broker
description: "LocalMemoryBroker is the in-process bus of a compio service, one bus shared by every core."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Local memory broker on compio

`LocalMemoryBroker` is the in-process bus of a compio service, one bus that every core shares.

[The memory broker](../../../memory/index.md) is the bus of a tokio service.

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

## The differences

The bus lives in `ruststream::memory::local` and comes with the `memory` and `compio` features.
It does not need the `tokio` feature, and it works the same when `tokio` is on.

`LocalMemoryBroker::<N>::new()` builds it: each subscription holds `N` messages, waiting or in hand.
A publish to a full subscription fails with `LocalMemoryError::Full`.

The bus sits behind a critical section, and its types are `Send`.
The binary depends on `critical-section` with the `std` feature.
