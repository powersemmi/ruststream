---
sidebar_position: 1
title: Layers of one router
description: "A publish layer added to a router wraps what that router publishes."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Layers of one router

A publish layer added to a router wraps what that router publishes.

Take one where a step belongs to the publishes of one module, or where its `Out` slots need the step.

## Example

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

## What it wraps

[`Router::publish_layer`](api:ruststream::runtime::Router::publish_layer) adds a [publish layer](./index.md) of either kind.
It wraps the router's replies, batch replies, `Out` slots, retry copies and dead letters.
It is called before the router's first `include`.

On a reply, a retry copy and a dead letter, the router's layers run first, then those of the router it is [merged](../../router.md) into, then the app's, then the send.
An `Out` slot runs the layers of its own router alone.
So the app's layers do not run on the slots of a router mounted with `include_router`, and a layer those publishes need goes on the router.

A router with publish layers has another type: its function returns `impl RouterDef<B>`, and each router is mounted by its own `include_router`.

## Once on every publish

The same layer on the app and on a router runs twice on that router's replies, retry copies and dead letters, and once on its slots.
To run a publish layer once on every publish:

- where no router has an `Out` slot, add it to the app alone;
- otherwise add it to every router, mount each with its own `include_router` and every handler through a router, and leave it off the app.

A router merged into one that has the layer runs it twice on its replies and copies.
