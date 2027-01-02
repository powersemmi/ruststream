---
description: "max_retries(n) says how many more times a failed message is tried, and dead_letter(name) is where it goes when no retry is left."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Retry cap

[`max_retries(n)`](api:ruststream::runtime::RouterWith::max_retries) says how many more times a failed message is tried, and [`dead_letter(name)`](api:ruststream::runtime::RouterWith::dead_letter) is where it goes when no retry is left.

`max_retries(n)` counts the retries on top of the first attempt: `max_retries(2)` allows three deliveries in all.
A delivery with no retry left that asks for one goes to the `dead_letter` destination, with its payload and headers.
A destination that takes no headers gets the payload alone.
A cap without a destination rejects that delivery, and a warning names the subscription.
With neither step a message is retried without a limit.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/retry.rs#declaration"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/retry.rs#declaration"
```

</TabItem>
</Tabs>

The two steps come right after `include`, before [`.out_retry(..)`](../retry-destination.md), the slot the dead-letter copy leaves through.
The cap holds for [`retry()`](../messages/handler-outcome.md), for [`retry_after(delay)`](../messages/retry-after.md), and for a [failure policy](../failure-policy.md) that retries after a panic or a decode failure.
Where the broker moves a spent delivery itself (a queue with a delivery limit and a dead-letter exchange), it gets the declaration at startup and applies it.

## A cap from the configuration

Zero is a value like any other, so an optional number from the configuration needs no branch.
Write `.dead_letter("payments.dead").max_retries(retries.unwrap_or(0))` on the mount.

## No retry

A `dead_letter(..)` alone allows no retry, and `max_retries(0)` beside it says the same aloud.
The first `retry()` or `retry_after(..)` sends the message to the dead letter, on every broker.
Without a retry there is nothing to count.

## One retry or more

A cap above zero needs something that counts the deliveries.
On the in-memory broker the broker counts.
Read [where the count comes from](./count-source.md) when another broker is in use or the service refuses to start with a cap.
