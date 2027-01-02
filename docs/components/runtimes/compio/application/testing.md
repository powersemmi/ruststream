---
sidebar_position: 9
title: Testing a compio app
description: "TestApp runs a compio service on the test's own compio runtime, with the same broker, settle, advance and Out slot assertions as on tokio."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Testing a compio app

`testing::compio::TestApp` runs a compio service's app on the test's own compio runtime, in a plain `#[test]` that blocks on one future.

[Testing](../../../application/testing/index.md) describes the harness on tokio.
The calls are the same: [`broker`](../../../application/testing/driving/broker.md), [`broker_named`](../../../application/testing/driving/broker-named.md), [`settle`](../../../application/testing/driving/settle.md), [`advance`](../../../application/testing/driving/advance.md), [`with`](../../../application/testing/stand-ins.md) and `shutdown`.

## Example

A service with one handler, and its test:

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/compio_handler.rs#service"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/compio_manual.rs#handler-service"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/compio_handler.rs#test"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/compio_manual.rs#handler-test"
```

</TabItem>
</Tabs>

## The differences

The harness runs the app as the one core of the test's runtime: every subscription and worker runs there, and a `threads(n)` mount runs as `n` workers.
The cores, the pinning and the hand-off between cores are left out.
`Core::current()` is core 0 of 1.

Messages go through `tb.broker::<B>().message(..)`.
`settle` returns once everything delivered is handled, continuations included, up to what waits on the clock.

One `TestApp` runs at a time on a thread.

<span id="replies" /><span id="out-slots" />

[`published`](../../../application/testing/records/published.md) reads a reply, and [`out`](../../../application/testing/records/out.md) reads an `Out` slot, as on tokio.

## Time

The harness holds the runner's virtual clock from `start` until it is dropped.
Retries, batch deadlines and [`ruststream::runtime::compio::time::sleep`](api:ruststream::runtime::compio::time::sleep) wait until `advance` moves the clock, and the app then handles what fell due.
A handler that calls `compio::time::sleep` directly waits on compio's own timers, and `advance` does not reach it.

### A retry on the virtual clock

A delayed retry is redelivered once `advance` has moved the clock past its delay:

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/compio_retry.rs#service"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/compio_manual.rs#retry-service"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/compio_retry.rs#advance"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/compio_manual.rs#advance"
```

</TabItem>
</Tabs>
