---
description: "An enum deriving InMessages declares several message types on one subscription: a rule picks the variant, and the document lists one message per variant."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Message sets

An enum deriving [`InMessages`](api:ruststream::InMessages) declares several message types on one subscription: a rule picks the variant, and the document lists one message per variant.

Each variant wraps one model, and the handler takes `&OrderEvent`, or `&[OrderEvent]` for a [batch](../batches.md).

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/in_messages.rs#set"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/in_messages.rs#set"
```

</TabItem>
</Tabs>

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/in_messages.rs#handler"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/in_messages.rs#handler"
```

</TabItem>
</Tabs>

## How the variant is picked

Take [by header](./by-header.md) when the producer can set a header, and start with this one.

Take [by function](./by-function.md) when the answer is in the payload or in several headers.

Take [by codec](./by-codec.md) for a schema registry, where only the codec knows what an id stands for.

Take [by order](./by-order.md) when nothing tells the messages apart but their shape.

## How a model decodes

Each model derives [`MessageInfo`](api:ruststream::MessageInfo), and the [AsyncAPI document](../../asyncapi/reports/message-sets.md) lists it by that name.
A model decodes by its own path: a `serde` type with the codec of the mount, a [`Deserialized`](api:ruststream::Deserialized) type, such as a [Protobuf](../codecs/protobuf.md) message, with its own reader.
So a JSON model and a Protobuf model can share a set.
A delivery that no variant takes is a decode failure, and the [failure policy](../failure-policy.md) drops it by default.
