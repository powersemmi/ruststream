---
sidebar_position: 3
title: and_after
description: "and_after attaches a continuation to an outcome: work that runs on a task of its own once the delivery is settled."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# and_after

[`and_after`](api:ruststream::runtime::HandlerOutcome::and_after) attaches a continuation to an outcome: work that runs on a task of its own once the delivery is settled.

`HandlerOutcome::ack().and_after(fut)` settles the delivery first, then runs `fut`.
A continuation attaches to any of the [outcomes](./handler-outcome.md), `drop()` and `retry()` included; a second `and_after` replaces the first.
On a batch each element carries its own continuation, so only the elements that asked for one run it.
Post-settle work is at most once: the delivery is already settled, so a lost or panicking continuation never brings it back.
Work whose loss must redeliver the message belongs in the body, before the settlement.
A graceful shutdown waits for running continuations within the app's `shutdown_timeout`.
With the tokio runtime on, the continuation's future is `Send` and runs on a task of its own.
On the embedded runtime alone it carries no `Send`, so it may hold the local bus's publisher or an `Rc`; the app's one task polls it.
With the heap it costs one allocation, the box the outcome made; without `alloc` it lives in a room of 128 bytes inside the outcome, and a capture past the room does not compile, as the [capacities of a device](../../application/embedded-runtime/capacities.md) show.
A test waits for them with [`drain`](../../application/testing/driving/drain.md).
A [hook](./hooks.md) on the context runs after the settlement too, gated by which settlement it was.
[`.error`](./error.md) beside it reacts to a failed publish the runtime made for the outcome; with both, `and_after` follows a publish that succeeded.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/post_settle.rs#single"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/post_settle.rs#single"
```

</TabItem>
</Tabs>

## One continuation per element

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/post_settle.rs#batch"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/post_settle.rs#batch"
```

</TabItem>
</Tabs>
