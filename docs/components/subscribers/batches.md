---
sidebar_position: 4
title: Batches
description: "A handler over &[T] runs once per batch the broker delivers; the mount site names the batch size, and the body settles the batch or each element."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Batches

A handler over `&[T]` runs once per batch the broker delivers; the mount site names the batch size, and the body settles the batch or each element.

The slice parameter is the whole declaration: a `&[T]` handler is a batch handler, and a `&T` handler is the single-message form of [`#[subscriber]`](./index.md).
[`batch(n)`](api:ruststream::runtime::SubscriberSettings::batch), one of the mount-site [settings](./mount-settings.md), caps each batch at `n` messages, and a batch handler does not mount without it.
The broker builds the batches, natively or through the framework's client-side buffer, and the body sees each batch as delivered.
A batch may hold fewer than `n` messages.
The batch's return value settles every element with one of the [outcomes](./messages/handler-outcome.md): [`HandlerOutcome`](api:ruststream::runtime::HandlerOutcome), `()`, `Result<(), E>` or `Result<HandlerOutcome, E>`.
In a `Result`, `Err(outcome)` settles every element by that outcome, and an error of any other type drops them all.
A `Vec<HandlerOutcome>` settles each element on its own, [`retry_after`](./messages/retry-after.md) included; a vector of the wrong length is a bug in the handler and panics under the subscriber's panic [failure policy](./failure-policy.md).
The same vector returned in `Err` settles element by element too.
An element that fails to decode is settled by the decode failure policy and never reaches the body.
A panic in the body settles the [whole batch](./failure-policy.md#a-panic-in-a-batch-handler).
The body gets one context per batch, with the broker's subscription-scoped fields only.
Per-message headers come with the elements when the parameter is [`&[Message<H, T>]`](api:ruststream::runtime::Message).
App-wide and router middleware wrap single-message handlers and do not apply to batch handlers.
In the manual form the body is an `impl Handle<[T]>`; `Ok(())` acks the batch and `Err(outcomes)` settles element by element.
A test reads the batches with [`batches`](../application/testing/subscriber-assertions/batches.md) and checks their sizes with [`assert_batch_sizes`](../application/testing/subscriber-assertions/assert-batch-sizes.md).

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

## A failed runtime publish

A single `HandlerOutcome` for the whole batch takes a one-shot `.error`: it runs once, with a `Failures` holding every element whose copy failed, in the batch's order.
The `and_after` beside it runs once, after the batch, when at least one copy was published.
A `Vec<HandlerOutcome>` gives each element its own one-shot `.error`.
On the embedded runtime the same holds: a batch mount takes `.retry_capacity::<CAP>()`, `.max_attempts(n).dead_letter(..)` and `.out_retry(..)`, and [its batches page](../application/embedded-runtime/batches.md) shows them.

## One outcome per element

A `Vec<HandlerOutcome>` settles element `i` with outcome `i`.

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

A batch of [`Deserialized`](./codecs/bytes.md) payloads takes `Out` slots and a reply as a decoded batch does; so does a batch of values the subscription lends.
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
