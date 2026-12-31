---
sidebar_position: 4
title: By order
description: "A message set with no rule tries its variants in order, and the first that decodes wins."
---

# By order

A message set with no rule tries its variants in order, and the first that decodes wins.

Take it when nothing tells the messages apart but their shape.

## Example

{/* single-form: a set with no rule is the derive alone; the manual tab's `decode` is the rule written out */}
```rust reference="crates/ruststream/examples/in_messages.rs#left_to_right"
```

Put the strictest model first.
The order is exact only as far as the formats are strict: a Protobuf reader skips the fields it does not know, so a payload of one Protobuf model may decode as another.
A JSON object with the right fields decodes as any model that has them.
The wrong model then wins silently.
Where that matters, name a rule instead.
Each attempt costs one decode, so a delivery of a late variant pays for every variant before it.
When every variant fails, that is one decode failure carrying each variant's error, settled by the [failure policy](../failure-policy.md).
