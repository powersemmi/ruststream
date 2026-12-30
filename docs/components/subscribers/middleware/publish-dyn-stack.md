---
sidebar_position: 4
title: PublishDynStack
description: "A PublishDynStack is a publish middleware chain assembled when the app starts and added as one publish layer."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# PublishDynStack

A `PublishDynStack` is a publish middleware chain assembled when the app starts and added as one publish layer.

A [`PublishDynStack`](api:ruststream::runtime::PublishDynStack) holds a list chosen when the app is built: from configuration, a loop or a feature flag.
A layer that writes no header is a [`BarePublishLayer`](api:ruststream::runtime::BarePublishLayer), and it goes into the list as it is.
A listed layer that writes headers implements [`PublishDynLayer`](api:ruststream::runtime::PublishDynLayer).
It gets the outgoing message and a [`PublishDynNext`](api:ruststream::runtime::PublishDynNext).
`next.run(out)` runs the rest of the list, then the layers added before the stack, then the send.
`PublishDynStack::new(list)` freezes the list, and the first element runs outermost.
The stack is a [`PublishLayer`](./publish-layer.md) itself, added with `RustStream::publish_layer` or `Router::publish_layer`, so it wraps the same publishes as any other.
Each element costs one boxed future and one dynamic call per publish, and the stack one box more: the future of the static layers and the send after the list.
The static layers around it stay free.
The layer has no macro form: the same impl serves both forms, and only the handler differs.

A list of `BarePublishLayer`s serves publishers [with headers and without](./publish-layer.md#publishers-without-headers).
A layer that implements `PublishDynLayer` itself is a header layer.
Startup refuses a list holding one over a publisher without headers, and names that layer.
A `Serialized` reply is the exception: it leaves without the list's header layers, and the app warns of it at startup.

## Example

The layer writes one header on every message that has none of that name.

{/* single-form: a PublishDynLayer impl has no macro form; the same code serves the macro and the manual service */}
```rust reference="crates/ruststream/examples/publish_dyn_stack.rs#layer"
```

The app builds one per header the configuration lists.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/publish_dyn_stack.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/publish_dyn_stack.rs#app"
```

</TabItem>
</Tabs>
