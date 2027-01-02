---
sidebar_position: 4
title: Batches
description: "A handler over &[T] runs once per batch the broker delivers; the mount site names the batch size, and the body settles the batch or each element."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Batches

A handler over `&[T]` runs once per batch the broker delivers; the mount site names the batch size, and the body settles the batch or each element.

A `&T` handler is the single-message form of [`#[subscriber]`](./index.md).
At the mount site, [`batch(n)`](api:ruststream::runtime::SubscriberSettings::batch) names the size.

## Example

One outcome settles the whole batch.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/subscriber_batch.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/subscriber_batch.rs#batch"
```

</TabItem>
</Tabs>

## Batch size

`batch(n)` is one of the [mount settings](./mount-settings.md), and a batch handler does not mount without it.
The broker builds the batches, natively or through the framework's client-side buffer.
A batch may hold fewer than `n` messages.

## What the body returns

One [outcome](./messages/handler-outcome.md) settles every element: a [`HandlerOutcome`](api:ruststream::runtime::HandlerOutcome), `()`, `Result<(), E>` or `Result<HandlerOutcome, E>`.
In a `Result`, `Err(outcome)` settles every element by that outcome, and an error of any other type drops them all.

A `Vec<HandlerOutcome>` settles each element on its own, returned as is or in `Err`.
A vector of the wrong length panics under the subscriber's panic [failure policy](./failure-policy.md).

In the manual form the body is an `impl Handle<[T]>`: `Ok(())` acks the batch and `Err(outcomes)` settles element by element.

## Failures and middleware

An element that fails to decode is settled by the decode failure policy and never reaches the body.
A panic in the body settles the [whole batch](./failure-policy.md#a-panic-in-a-batch-handler).

App-wide and router middleware wrap single-message handlers and do not run on batches.

## Headers and context

The body gets one context per batch, with the broker's subscription-scoped fields only.
Per-message headers come with the elements when the parameter is [`&[Message<H, T>]`](api:ruststream::runtime::Message).

A test reads the [batches](../application/testing/subscriber-assertions/batches.md) and checks [their sizes](../application/testing/subscriber-assertions/assert-batch-sizes.md).

## One outcome per element

A `Vec<HandlerOutcome>` settles element `i` with outcome `i`, a [`retry_after`](./messages/retry-after.md) included.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/subscriber_batch.rs#per_element"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/subscriber_batch.rs#per_element"
```

</TabItem>
</Tabs>

## Raw elements with a slot

A batch of [`Deserialized`](./codecs/bytes.md) payloads, or of values the subscription lends, takes `Out` slots and a reply as a decoded batch does.
The elements borrow the deliveries' bytes, and no codec runs on the way in.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/subscriber_batch.rs#raw_slot"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/subscriber_batch.rs#raw_slot"
```

</TabItem>
</Tabs>

## A failed runtime publish

One `HandlerOutcome` for the whole batch takes one [`.error`](./messages/error.md), and a `Vec<HandlerOutcome>` one per element.
The `and_after` beside the batch's `.error` runs once, when at least one copy was published.

On the embedded runtime, see [its batches page](../runtimes/embassy/subscribers/batches.md).
