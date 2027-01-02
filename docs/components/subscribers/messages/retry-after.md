---
sidebar_position: 2
title: retry_after
description: "retry_after(delay) asks for the delivery back no sooner than the delay, for a condition that will pass."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# retry_after

[`retry_after(delay)`](api:ruststream::runtime::HandlerOutcome::retry_after) asks for the delivery back no sooner than the delay, for a condition that will pass.

It is one of the [outcomes](./handler-outcome.md), next to an immediate `retry()`.
A zero delay redelivers at once, so write `retry()` when no delay is meant.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/retry.rs#retry_after"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/retry.rs#retry_after"
```

</TabItem>
</Tabs>

## A broker that delays by itself

A broker with native delayed redelivery holds the delivery and returns it after the delay.
The in-memory broker is one: the delivery comes back to the same subscriber, and nothing is published.

A delivery with no retry left does not come back after a `retry_after`: it goes to the dead letter, or is rejected where none is declared.
Under a [dead letter](../retry-cap/index.md#no-retry) alone, that happens at the first `retry_after`.

## A broker where the runtime publishes a copy

The runtime drops the delivery and publishes a copy back to the subscription after the delay, through the [`Retry`](../retry-destination.md) slot.

The copy is at most once over the delay: a process that exits before the timer fires loses it.

A graceful shutdown waits for pending copies within the app's [`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout), and a copy still waiting at the deadline is lost.
Without a timeout the stop lasts as long as the longest pending delay.

A copy that fails to publish reaches the handler's [`.error`](./error.md).

## A broker that cannot delay

Where the broker moves the deliveries itself and cannot delay them, the delivery comes back at once.
A warning in the log names the subscription and says that the delay is dropped.

A failure that lasts then comes back over and over, and only the broker can apply a [cap](../retry-cap/index.md) there, so declare one where it does.

## Counting the retries

Each copy the runtime publishes carries the [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) (`x-ruststream-retry-count`), one higher every time.
Where the publisher writes no headers at the destination, the copy is the payload alone.

How many times a delivery may come back is the registration's [`max_retries`](../retry-cap/index.md).

## In a test and on a device

A test runs on a paused clock (`#[tokio::test(start_paused = true)]`), and [`tb.advance(delay)`](api:ruststream::testing::TestApp::advance) [brings the delivery back](../../application/testing/driving/advance.md).

On the embedded runtime a copy waits in a store the mount sizes, and a [full store](../../application/embedded-runtime/retries.md) loses it unless `.error` takes it.

## Per element of a batch

A batch body sets a delay per element, and only those elements come back.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/retry.rs#batch_retry_after"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/retry.rs#batch_retry_after"
```

</TabItem>
</Tabs>
