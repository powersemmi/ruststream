---
sidebar_position: 7
title: Attempts
description: "max_attempts(n) ends a message that keeps coming back, and dead_letter(name) is where it goes then."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Attempts

[`max_attempts(n)`](api:ruststream::runtime::RouterWith::max_attempts) ends a message that keeps coming back, and [`dead_letter(name)`](api:ruststream::runtime::RouterWith::dead_letter) is where it goes then.

`max_attempts(n)` counts the deliveries one message gets, the first one included.
The delivery that reaches the cap is not retried: it is published to the `dead_letter` destination with its payload and headers.
A destination that takes no headers gets the payload alone.
A cap without a destination rejects the delivery instead, and a warning names the subscription.
A [`retry()`](./messages/handler-outcome.md) and a [`retry_after(delay)`](./messages/retry-after.md) are both capped.
So is a [failure policy](./failure-policy.md) of `retry` or `retry_after`, after a panic or a decode failure.
A [panic in a batch handler](./failure-policy.md#a-panic-in-a-batch-handler) counts for each message of the batch.
Where the broker moves a spent delivery itself (a queue with a delivery limit and a dead-letter exchange), the declaration reaches the subscription descriptor at startup, and the broker applies it.
The two steps come right after `include`, before [`.out_retry(..)`](./retry-destination.md), the slot the dead-letter copy leaves through, and each is written once.

## One attempt

`max_attempts(1)`, a `dead_letter(..)` on its own, and the two together allow one attempt.
The first failure is the last one: no retry copy exists, so there is nothing to count, and the service starts on any subscription.
A dead letter alone takes the first failure: a `retry()`, from the handler or from a failure policy after a panic or a decode failure, sends the delivery there.
A `retry_after` on a broker that holds the delay itself goes back to the broker under a dead letter alone; `max_attempts(1)` beside it sends that delivery to the dead letter too.

Where the types at the mount site already say that nothing counts, `max_attempts(..)` does not compile at any number.
There, a single attempt is a dead letter alone, or [`HandlerOutcome::drop()`](./messages/handler-outcome.md) on a failure.

## A source of the count

A cap above one needs a source of the count.
Either the broker counts the deliveries of the subscription itself, and the subscription declares that.
Or the count travels with the message: a retry publishes a copy of the delivery back to the subscription, with the number in a header.
That takes a publisher that writes the header and a subscription that reads it.
The subscription reads it where its descriptor's copies carry headers and the format it opens in has them.
A broker that moves a spent delivery itself needs neither.

The cap reads the broker's count where a delivery reports one, through [`redelivery_count`](api:ruststream::IncomingMessage::redelivery_count), and the framework's [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) otherwise.
A subscription mode whose descriptor [says it keeps no count](api:ruststream::CountsDeliveries::uncounted) is read by the header alone.
The in-memory broker reports its deliveries, so the cap there counts its redeliveries.

Where nothing counts, one of these fixes it.
A subscription mode that says why it keeps no count names its own way out, and the startup error prints that in place of this list.

- Name a publisher that writes headers with `.out_retry(policy)` after the declaration, or remove the `.out_retry(..)` that names one without them.
- Subscribe in a mode in which the broker counts the deliveries itself, if the subscription has one.
- Where the subscription reads the payload alone, read it in a format with headers, if the broker offers one; no publisher named with `.out_retry(..)` helps there.
- Declare `max_attempts(1)`, which ends a message at its first failure, or remove `.max_attempts(..)`.

Where the types at the mount site already say that nothing counts, the registration does not compile.
Where only a value says so, a destination name, a format or a subscription mode, the service refuses to start, and the error names the subscription and the remedy.
The exception is a name a transform chooses per delivery, which is only warned about.
A subscription that reads no headers is refused even then.
A function generic over its descriptor that declares a cap or a dead letter also states in its bounds how the descriptor sends retry copies, as `S: SubscriptionSource<C, Copies = AddressedCopies>` with the connected type of the broker for `C`.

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
