---
sidebar_position: 5
title: error
description: "error tells the handler when a publish the runtime makes for it fails: a retry copy, a dead-letter copy or a reply."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# error

[`error`](api:ruststream::runtime::HandlerOutcome::error) tells the handler when a publish the runtime makes on its behalf fails.

Three publishes are the runtime's: a [`retry_after`](./retry-after.md) copy, a [dead-letter](../retry-cap/index.md) copy and an [`out_reply`](../publishing/replies.md) reply.
The continuation receives [`Failures`](api:ruststream::runtime::Failures), one [`Failed`](api:ruststream::runtime::Failed) per message that did not go out.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/retry_error.rs#error"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/retry_error.rs#error"
```

</TabItem>
</Tabs>

The handler retries at its cap, so the retry becomes a dead letter, and the dead-letter copy does not go out.
A publish layer of the app refused it.

## What `error()` holds

- The publisher's own error. Downcast it to the broker's error type to tell a transient failure, such as a refused connection, from a permanent one, such as a rejected message.
- A [`PipelinePublishError`](api:ruststream::runtime::PipelinePublishError), for a retry or dead-letter copy that went through [publish layers](../middleware/publish-layer/index.md), the app's or a router's. The cause is its `source()`: the publisher's error, or that of a layer that refused the message. A reply hands the cause over as it is.
- The encode error, such as the codec's [`CodecError`](api:ruststream::codec::CodecError), for a reply that did not encode.

## Sending the message again

`message()` is the message the runtime tried to send, with its destination, bytes and headers.
It is a [`Serialized`](api:ruststream::Serialized) value, so another `Out` republishes it as it was.

Its bytes are `None` where the publisher took the payload buffer and did not give it back.
Such a message cannot be republished.

## When it runs

The continuation runs once, after the delivery is settled.
The handler never runs again because a runtime publish failed.

Without `.error`, the failure is logged and the delivery stays acknowledged.
The publish is not repeated: the message is lost unless the broker took it.

On a [`BrokerMoves`](api:ruststream::BrokerMoves) subscription the runtime publishes no retry or dead-letter copy, so there `.error` hears of a failed reply only.

On the embedded runtime a [full retry store](../../application/embedded-runtime/retries.md) is a failed publish too, and without `alloc` the message can come [without its bytes](../../application/embedded-runtime/capacities.md).

`.error` combines with [`and_after`](./and-after.md) on an outcome and with [`then`](./hooks.md) on the context.
The success half runs once the publish succeeded, `.error` once it failed.

## A batch

A batch handler that returns one outcome per element attaches `.error` to each.
One `HandlerOutcome` for the whole batch runs its `.error` once, with every element whose copy failed, in the batch's order.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/retry_error.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/retry_error.rs#batch"
```

</TabItem>
</Tabs>

## A reply

A reply has no outcome to carry `.error`, so the handler registers it on the context with [`ctx.after(outcome).error(..)`](api:ruststream::runtime::After::error).
When the replies of a batch fail to publish, the continuation receives every one of them.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/retry_error.rs#reply"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/retry_error.rs#reply"
```

</TabItem>
</Tabs>
