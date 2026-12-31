---
sidebar_position: 2
title: By function
description: "A function of your own reads the delivery and names the model of a message set."
---

# By function

A function of your own reads the delivery and names the model of a message set.

Take this rule when the answer is in the payload or in several headers.

## Example

{/* single-form: the rule is a plain function; the manual tab writes the same function inside its `InMessages` impl */}
```rust reference="crates/ruststream/examples/in_messages.rs#discriminate"
```

`#[in_messages(discriminate = path)]` names the function, which sees the headers and the raw payload.
The derive generates the kind enum it returns, `OrderUpdateKind` for a set `OrderUpdate`, with one unit variant per model.
`None` is a decode failure that names the set, settled by the [failure policy](../failure-policy.md).
A broker crate may ship such a function for its own format.
