---
description: "max_attempts(n) ends a message that keeps coming back, and dead_letter(name) is where it goes then."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Attempts

[`max_attempts(n)`](api:ruststream::runtime::RouterWith::max_attempts) ends a message that keeps coming back, and [`dead_letter(name)`](api:ruststream::runtime::RouterWith::dead_letter) is where it goes then.

`max_attempts(n)` counts the deliveries one message gets, the first one included.
A delivery that reaches the cap and asks for a retry goes to the `dead_letter` destination instead, with its payload and headers.
A destination that takes no headers gets the payload alone.
A cap without a destination rejects that delivery, and a warning names the subscription.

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

## One attempt

`max_attempts(1)`, a `dead_letter(..)` on its own, or both allow one attempt: the first failure is the last.
One attempt needs no count.
A dead letter alone takes the first `retry()`, from the handler or a failure policy.
A `retry_after` may [still go back to the broker](../messages/retry-after.md#a-broker-that-delays-by-itself).

## More than one attempt

A cap above one needs something that counts the attempts.
On the in-memory broker the broker counts.
Read [where the count comes from](./count-source.md) when another broker is in use or the service refuses to start with a cap.
