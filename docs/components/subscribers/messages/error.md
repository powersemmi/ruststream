---
sidebar_position: 5
title: error
description: "error tells the handler when a publish the runtime makes for it fails: a retry copy, a dead-letter copy or a reply."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# error

[`error`](api:ruststream::runtime::HandlerOutcome::error) tells the handler when a publish the runtime makes on its behalf fails.

Three publishes are the runtime's: the delayed copy of a [`retry_after`](./retry-after.md), the copy that goes to a declared [dead letter](../retry-cap.md), and the reply of an [`out_reply`](../publishing/replies.md).
A publish in the handler body returns a `Result`; for these three, `.error` gives the handler the same control.

The continuation receives [`Failures`](api:ruststream::runtime::Failures), one [`Failed`](api:ruststream::runtime::Failed) per message that did not go out.
`error()` is the cause.
When the publisher fails, it is the publisher's own error: downcast it to the broker's error type to tell a transient failure, such as a refused connection, from a permanent one, such as a message the broker rejected.
Where [publish layers](../middleware/publish-layer.md) run, the app's or a router's, the cause is the error the layers returned: the publisher's own, passed on, or that of a layer that refused the message.
A reply hands it over as it is; a retry or dead-letter copy that went through the layers hands over a [`PipelinePublishError`](api:ruststream::runtime::PipelinePublishError), and the cause is its `source()`.
A reply that fails to encode never reaches the publisher, and its cause is the encode error, such as the codec's [`CodecError`](api:ruststream::codec::CodecError).
On the embedded runtime, a delayed retry copy that finds the mount's store of copies full fails with [`NoFreeRecordError`](api:ruststream::runtime::NoFreeRecordError).
`message()` is the message the runtime tried to send, with its destination, bytes and headers.
It is a [`Serialized`](api:ruststream::Serialized) value, so another `Out` republishes it as it was.
Its bytes are `None` where the publisher took the payload buffer and did not give it back, and such a message cannot be republished.
Without `alloc` the refused message waits in a place of the subscription's, and its bytes are `None` as well where every place was taken; the embedded runtime page shows [how many places a mount keeps](../../application/embedded-runtime.md#capacities).

The continuation runs once, after the delivery is settled.
The handler never runs again because a runtime publish failed.

Without `.error`, the failure is logged with the subscription, the destination, the message type and the error, the delivery stays acknowledged, and the publish is not repeated: the message is lost unless the broker took it.

On a subscription whose broker moves deliveries itself ([`BrokerMoves`](api:ruststream::BrokerMoves)), the runtime publishes no retry or dead-letter copy, so no copy's failure reaches the continuation.
A reply is still published there, and a failed reply reaches `.error` as on any other subscription.
Each outcome that carries `.error` there logs a warning naming the subscription.

`.error` combines with [`and_after`](./and-after.md) on an outcome and with [`then`](./hooks.md) on the context: the success half runs once the publish succeeded, `.error` once it failed.
The embedded runtime's forms, rooms and costs are in the rustdoc of [`HandlerOutcome::error`](api:ruststream::runtime::HandlerOutcome::error) and [`After::error`](api:ruststream::runtime::After::error).

## Example

### On the outcome

The handler retries once at its cap, so the retry becomes a dead letter, and the dead-letter copy does not go out.
A publish layer of the app refused it, so the cause is the `source()` of a `PipelinePublishError`.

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

### A batch

A batch handler that returns one outcome per element attaches `.error` to each; its `Failures` holds that element's failure.
A `#[subscriber]` batch body that returns a single `HandlerOutcome` runs its `.error` once, with the failure of every element whose copy failed, in the batch's order.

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

### A reply

A reply has no outcome to carry `.error`, so the handler registers it on the context: [`ctx.after(outcome).error(..)`](api:ruststream::runtime::After::error).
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
