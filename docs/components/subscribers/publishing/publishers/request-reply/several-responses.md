---
sidebar_position: 2
title: Several responses
description: "A request whose response is a message set gets one of several messages back."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Several responses

A request whose response is a message set gets one of several messages back.

Take a set when the service answers with one of several messages, such as stock left or sold out.

## Example

The request names the set as its response.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#enum"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#enum"
```

</TabItem>
</Tabs>

A response takes its variant as a delivery does in any [message set](../../../message-sets/index.md), and this set takes the [first that decodes](../../../message-sets/by-order.md).

## Responses told apart by the codec

Where only the codec can tell the responses apart, declare the set [`by_codec`](../../../message-sets/by-codec.md).

The handler then names the codec in the type of its slot, `Out<impl Requester<Registry>, Marker>`, or in the manual form `ResponseCodec = Registry` on its [`OutEntry`](api:ruststream::runtime::OutEntry::ResponseCodec).
The mount site has to read the responses with that codec, named here by `.response_codec(Registry)`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/response_codec.rs#by_codec"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/response_codec.rs#by_codec"
```

</TabItem>
</Tabs>
