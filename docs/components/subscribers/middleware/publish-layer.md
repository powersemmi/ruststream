---
sidebar_position: 2
title: PublishLayer
description: "A publish layer wraps the messages handlers publish, across the app or one router: it changes the message, observes the send, or refuses it."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# PublishLayer

A publish layer wraps the messages handlers publish, across the app or one router: it changes the message, observes the send, or refuses it.

A [`PublishLayer`](api:ruststream::runtime::PublishLayer) gets the [`Outgoing`](api:ruststream::runtime::Outgoing) message and a [`PublishNext`](api:ruststream::runtime::PublishNext).
`next.run(out)` runs the layers after it and then the broker send.
Before that call the layer may change the message, its headers for one; after it, the layer sees the send's result.
An error returned without the call refuses the publish.
[`RustStream::publish_layer`](api:ruststream::runtime::RustStream::publish_layer) adds a layer to the app, before the first `with_broker`; the layer is `Clone`.
It wraps replies, batch replies, retry copies, dead letters and the `Out` slots of handlers included in a broker scope.
A `Serialized` reply goes to the broker as it is and runs no publish layer, neither the app's nor a router's.
[`Router::publish_layer`](api:ruststream::runtime::Router::publish_layer) adds a layer to [one router](#a-layer-of-one-router).
A message passes its position's [transforms](../publishing/transforms/publish-transform.md) first, then the router's publish layers, then the app's, then the send.
The last publish layer added runs outermost, the reverse of the order of handler [layers](./layer.md).
The chain is one type, with no dynamic call.
A layer has no macro form: the same impl serves both forms, and only the handler differs.
A chain chosen when the app starts goes into a [`PublishDynStack`](./publish-dyn-stack.md).

Set a header only where the message has none, so that a retry copy or a dead letter keeps the one it came with.
A publisher that writes no headers at the destination refuses a message a layer gave one, so put a layer that writes headers on the routers whose publishers take them.
A [retry copy or a dead letter](../retry-destination.md) leaves for such a destination as the payload alone, with a warning.

## Example

The layer names the service on every message that names none.

{/* single-form: a PublishLayer impl has no macro form; the same code serves the macro and the manual service */}
```rust reference="crates/ruststream/examples/publish_layer.rs#layer"
```

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/publish_layer.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/publish_layer.rs#app"
```

</TabItem>
</Tabs>

## A layer of one router

`Router::publish_layer` wraps what one router publishes: replies, batch replies, `Out` slots, retry copies and dead letters.
It is called before the router's first `include`.
On a reply, a retry copy and a dead letter, the router's layers run first, then those of the router it is [merged](../router.md) into, then the app's, then the send.
An `Out` slot runs the layers of its own router alone.
So the app's layers do not run on the slots of a router mounted with `include_router`, and a layer those publishes need goes on the router.

The same layer on the app and on a router runs twice on that router's replies, retry copies and dead letters, and once on its slots.
To run a publish layer once on every publish:

- where no router has an `Out` slot, add it to the app alone;
- otherwise add it to every router, mount each with its own `include_router` and every handler through a router, and leave it off the app.

A router merged into one that has the layer runs it twice on its replies and copies.

A router with publish layers has another type: its function returns `impl RouterDef<B>`, and each router is mounted by its own `include_router`.

The orders and payments modules each add the layer to their router, and the app adds no layer of its own.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/publish_layer.rs#router"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/publish_layer.rs#router"
```

</TabItem>
</Tabs>
