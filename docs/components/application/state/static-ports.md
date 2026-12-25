---
sidebar_position: 4
title: Static ports
description: "A handler generic over the service's adapters is compiled for each set of them, and nothing is dispatched through dyn."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Static ports

A handler generic over the service's adapters is compiled for each set of them, and nothing is dispatched through `dyn`.

Static ports keep the adapters of a service behind one type parameter.
One trait groups them as associated types, and each implementation of it is a set.
The app is a generic function, so production and a test build it with different sets.

A handler takes the parameter as any generic function does: `async fn accept<P: Ports>(..)`, with bounds and a `where` clause.
It reads its adapters as `State<Checkout<P>>`.
`#[derive(FromRef)]` does not take a generic state, so the [`FromRef`](api:ruststream::runtime::FromRef) impl is written by hand.
By hand, the handler is a type generic over the set that implements [`Handle`](api:ruststream::runtime::Handle).

With the macro, the mount site names the handler's own parameters first.
Then comes one `_` for each `Out` slot.
The last `_` is the state.
A handler without slots is mounted as `accept::<P, _>`.
A handler with a single slot is mounted as `accept::<P, _, _>`.
A handler whose `&mut Context` parameter names the state takes no `_` for it.

With the macro, a type or const parameter may stand in these places:

- `State<Checkout<P>>`, [`Ctx`](api:ruststream::runtime::Ctx) and an extractor of your own;
- the bounds of an `Out`;
- the state that the `&mut Context` parameter names;
- the return type of a handler without `reply`;
- the body, a const parameter included;
- `workers(N)` and `reply(P::DEST)` in the attribute.

With the macro, a parameter is refused in these places:

- the message input, the typed headers, the reply type and the message set of an `Out`: the [AsyncAPI](../../asyncapi/index.md) document reads these schemas where the handler is declared, and a parameter has none there;
- the slot marker of an `Out`: the marker is a unit type the handler and the mount site both name as a value, so it takes no parameter.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/static_ports.rs#ports"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/static_ports.rs#ports"
```

</TabItem>
</Tabs>
