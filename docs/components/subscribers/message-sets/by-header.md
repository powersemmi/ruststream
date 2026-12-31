---
sidebar_position: 1
title: By header
description: "A header of the delivery names the model of a message set."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# By header

A header of the delivery names the model of a message set.

Start with this rule when the producer can set a header.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/in_messages.rs#models"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/in_messages.rs#models"
```

</TabItem>
</Tabs>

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

`#[in_messages(header = "event")]` on the enum names the header, and `#[in_messages(value = "..")]` on each variant names the value that picks it.
A producer sets the header through the [header contract](../typed-headers/outgoing.md) of its message type.
A delivery without the header, or with a value no variant declares, is a decode failure that names the header and the value seen.
The [failure policy](../failure-policy.md) settles it.
In the [AsyncAPI document](../../asyncapi/reports/message-sets.md), each message's headers schema lists the header with its `const` value.
