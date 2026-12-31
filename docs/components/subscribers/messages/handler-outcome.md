---
sidebar_position: 1
title: Outcomes
description: "What the handler body returns settles the delivery: a HandlerOutcome, nothing at all, or a Result."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Outcomes

What the [handler](../index.md) body returns settles the delivery: a [`HandlerOutcome`](api:ruststream::runtime::HandlerOutcome), nothing at all, or a `Result`.

[`HandlerOutcome::ack()`](api:ruststream::runtime::HandlerOutcome::ack) acknowledges the delivery, and the broker forgets it.
[`HandlerOutcome::retry()`](api:ruststream::runtime::HandlerOutcome::retry) asks for it again at once; on the in-memory broker it returns to the same subscriber.
[`HandlerOutcome::drop()`](api:ruststream::runtime::HandlerOutcome::drop) rejects it without a redelivery; a broker with a dead-letter policy of its own applies it.
`HandlerOutcome::retry_after(delay)` is the fourth settlement, described on the [retry_after](./retry-after.md) page.
A body that returns `()` acks every delivery.
A body that returns `Result<(), E>` acks on `Ok`.
A body that returns `Result<HandlerOutcome, E>` settles by the inner outcome on `Ok`.
In both, an outcome returned in `Err` settles by that outcome, so `map_err` before `?` chooses the settlement.
An error of any other type drops the delivery, and its value is discarded, so log it in the body when it matters.
A batch body answers the same way, with one `HandlerOutcome` for the whole slice or a `Vec<HandlerOutcome>` with one per element.
A manual body always returns `Result<(), HandlerOutcome>`: `Ok(())` acks, and `Err(outcome)` settles by that outcome.
A `retry()` with no cap declared comes back for as long as the body keeps asking; the [attempt cap](../retry-cap/index.md) ends that.
Any outcome can carry work for after the settlement with [`and_after`](./and-after.md).
A panic or a payload that does not decode is settled by the [failure policy](../failure-policy.md) instead.
A test reads the settlements with [`outcomes`](../../application/testing/subscriber-assertions/outcomes.md).

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/handler_outcome.rs#outcome"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/handler_outcome.rs#outcome"
```

</TabItem>
</Tabs>

## Nothing to decide

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/handler_outcome.rs#unit"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/handler_outcome.rs#unit"
```

</TabItem>
</Tabs>

## An error drops the delivery

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/handler_outcome.rs#result"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/handler_outcome.rs#result"
```

</TabItem>
</Tabs>

## An outcome or an error

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/handler_outcome.rs#result_outcome"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/handler_outcome.rs#result_outcome"
```

</TabItem>
</Tabs>

## An outcome in `Err`

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/handler_outcome.rs#outcome_in_err"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/handler_outcome.rs#outcome_in_err"
```

</TabItem>
</Tabs>
