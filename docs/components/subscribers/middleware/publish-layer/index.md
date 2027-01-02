---
description: "A publish layer wraps the messages handlers publish, across the app or one router: it changes the message, observes the send, or refuses it."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# PublishLayer

A publish layer wraps the messages handlers publish, across the app or one router: it changes the message, observes the send, or refuses it.

Take one for a step that many publishes share; a step of one publish position is a [transform](../../publishing/transforms/publish-transform.md).

- A layer that writes no header implements [`BarePublishLayer`](api:ruststream::runtime::BarePublishLayer). It runs over every publisher.
- A layer that writes headers implements [`PublishLayer`](api:ruststream::runtime::PublishLayer). It runs over publishers whose messages have headers, and is [left out](#publishers-without-headers) of the others.

Implement `BarePublishLayer` unless the layer writes a header: a layer that counts, refuses or changes the payload is one.
It gets a [`BareOutgoing`](api:ruststream::runtime::BareOutgoing), the destination and the payload, and a [`BarePublishNext`](api:ruststream::runtime::BarePublishNext).
A `PublishLayer` gets the [`Outgoing`](api:ruststream::runtime::Outgoing) message, headers included, and a [`PublishNext`](api:ruststream::runtime::PublishNext).

## Example

### A layer that writes no header

The layer adds up the payload bytes of the publishes that succeeded.

{/* single-form: a BarePublishLayer impl has no macro form; the same code serves the macro and the manual service */}
```rust reference="crates/ruststream/examples/publish_layer.rs#bare-layer"
```

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/publish_layer.rs#bare-app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/publish_layer.rs#bare-app"
```

</TabItem>
</Tabs>

### A layer that writes headers

The layer names the service on every message it publishes that names none.
Set a header only where the message has none, so that a retry copy or a dead letter keeps the one it came with.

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

## What a layer does with a message

In both kinds `next.run(out)` runs the layers after it and then the broker send.
Before that call the layer may change the message; after it, the layer sees the send's result.
An error returned without the call refuses the publish.
A layer that returns `Ok(())` without the call drops the message, and the publish reports success.

A layer has no macro form: the same impl serves both forms, and only the handler differs.
A chain chosen when the app starts goes into a [`PublishDynStack`](../publish-dyn-stack.md).

## What the layers wrap

[`RustStream::publish_layer`](api:ruststream::runtime::RustStream::publish_layer) adds a layer of either kind to the app, before the first `with_broker`; the layer is `Clone`.
It wraps replies, batch replies, retry copies, dead letters and the `Out` slots of handlers included in a broker scope.
Publishes inside a transaction a handler opens run no publish layer.
The app's layers do not run on the slots of a router mounted with `include_router`: a layer those publishes need goes on the router.
[`Router::publish_layer`](api:ruststream::runtime::Router::publish_layer) adds a layer to [one router](./router.md).

A `Serialized` reply, with its ready bytes, is wrapped as an encoded one is.
Its bytes meet no codec and no transform.

A message passes its position's [transforms](../../publishing/transforms/publish-transform.md) first, then the router's publish layers, then the app's, then the send.
The last publish layer added runs outermost, the reverse of the order of handler [layers](../layer.md).
The two kinds stack in any order.

## Publishers without headers

The messages of some publishers are the payload alone; they declare [`Bare`](api:ruststream::Bare).
Others pick the envelope by the destination's name and answer `carries_headers(destination)`.

A `PublishLayer` runs where the messages of a publisher have headers, and is left out where they have none.
A layer that is left out does not run: it neither counts nor refuses nor changes the message.
The other layers run.

The choice is made for each publisher, not for each subscription.
A subscription that reads bare payloads and replies in an envelope with headers has the layer on its replies and not on its retry copies.
A `Serialized` reply follows the same rule.
A publisher's `base_headers` go on a message only where the destination it leaves for keeps headers, whichever transform or layer named it.

The app warns of each layer and destination left out.
At startup it names what is known when a subscription opens: the layer, the subscription, what is published and the destination.
A destination the broker learns later, or one known only at the publish, is named at the first such publish.

A header written before a layer renames the message stays on it, and a publisher that writes no headers there refuses the message.
For a name known only at the publish, a publisher that writes no headers to it refuses a message the call site or a transform gave headers.
The publish returns that error to the caller.
A [retry copy or a dead letter](../../retry-destination.md) has no caller, so it leaves there as the payload alone, with a warning.

## Copies

A retry copy or a dead letter passes the layers with the payload and the headers of the delivery.
So a layer that rewrites every payload, with compression or a frame, rewrites the copies too.
That is right only where the reading side undoes it in the delivery itself, before the handler and its codec.
A frame that needs no I/O belongs in a [custom codec](../../codecs/custom-codec.md), which copies bypass.
