---
sidebar_position: 4
title: ToRequester
description: "ToRequester sends a reply to the address the question names, with the question's correlation id, so an answering handler only returns the answer."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# ToRequester

[`ToRequester`](api:ruststream::runtime::ToRequester) sends a reply to the address the question names, with the question's correlation id, so an answering handler only returns the answer.

A service that asks through a [`Requester`](../publishers/request-reply.md) sends its question with two headers: `reply-to`, the address of the answer, and `correlation-id`, where its broker matches answers by it.
The transform reads both off the delivery and copies neither.
It is a [naming transform](./naming-transform.md), so the reply type leaves its destination open: it derives `Outgoing` without a `name`.
A message that names no address is answered on the name of the mount site, which is also what the generated document reports.
It sets none of the broker's per-message settings, so it mounts on every broker.
A [`Serialized`](api:ruststream::runtime::Serialized) reply takes no transforms: a handler that answers in a wire format of its own publishes the answer through a [slot](../out-slots.md), `.to(..)` the address it reads from the headers.

## Example

The handler returns the answer.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#responder"
```

</TabItem>
</Tabs>

The mount site sends it back to the one who asked.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#app"
```

</TabItem>
</Tabs>
