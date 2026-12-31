---
sidebar_position: 4
title: ToRequester
description: "ToRequester sends a reply to the address the request names, with the request's correlation id, so a responding handler only returns the response."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# ToRequester

[`ToRequester`](api:ruststream::runtime::ToRequester) sends a reply to the address the request names, with the request's correlation id, so a responding handler only returns the response.

A [`Requester`](../publishers/request-reply/index.md) sends its request with two headers: `reply-to`, the address of the response, and `correlation-id`, where its broker matches responses by it.
The transform reads both off the delivery and copies neither.
It is a [naming transform](./naming-transform.md), so the reply type leaves its destination open: it derives `Outgoing` without a `name`.
The reply to a message that names no address goes to the name of the mount site, which is also what the generated document reports.
It sets none of the broker's per-message settings, so it mounts on every broker.
A [`Serialized`](api:ruststream::runtime::Serialized) reply takes no transforms: a handler that responds in a wire format of its own publishes the response through a [slot](../out-slots.md), `.to(..)` the address it reads from the headers.

## Example

The handler returns the response.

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

The mount site sends it back to the requester.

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
