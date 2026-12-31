---
sidebar_position: 4
title: Static ports
description: "A handler generic over the service's adapters is compiled for each set of them, and nothing is dispatched through dyn."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Static ports

A handler generic over the service's adapters is compiled for each set of them, and nothing is dispatched through `dyn`.

One trait groups the adapters as associated types, and each implementation of it is a set.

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

The app is a generic function, so production and a test build it with different sets.
The mount site names the handler's parameters, `accept::<P>`, and the slots and the state are inferred.

The handler reads its adapters as `State<Checkout<P>>`.
`#[derive(FromRef)]` does not take a generic state, so write the [`FromRef`](api:ruststream::runtime::FromRef) impl by hand.
Without the macro, the handler is a type generic over the set that implements [`Handle`](api:ruststream::runtime::Handle).

With the macro, a type or const parameter may stand in:

- `State<Checkout<P>>`, [`Ctx`](api:ruststream::runtime::Ctx) and an extractor of your own;
- the bounds of an `Out`;
- the state that `&mut Context` names;
- the return type of a handler without `reply`;
- the body;
- `workers(N)` and `reply(P::DEST)` in the attribute.

It may not stand in:

- the message input, the typed headers, the reply type or the message set of an `Out`, whose schemas the [AsyncAPI](../../asyncapi/index.md) document reads where the handler is declared;
- the slot marker of an `Out`, a unit type both sides name as a value.
