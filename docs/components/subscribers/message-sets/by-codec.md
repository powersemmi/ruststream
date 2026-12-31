---
sidebar_position: 3
title: By codec
description: "The decode codec reads a frame from the payload and names the model of a message set."
---

# By codec

The decode codec reads a frame from the payload and names the model of a message set.

Take this rule for a schema registry, where only the codec knows which record a schema id stands for.

## Example

{/* single-form: the codec impl is plain Rust, and the rule is the derive alone */}
```rust reference="crates/ruststream/examples/in_messages.rs#by_codec"
```

Mount the handler under that codec, with [`Router::with_codec`](api:ruststream::runtime::Router::with_codec) or [`with_broker_codec`](api:ruststream::runtime::RustStream::with_broker_codec).
The codec declares what it reads from a payload in its `Frame`.
It implements [`FrameNames`](api:ruststream::codec::FrameNames) once for each model it can name, and the set decodes the first model the frame names.
A frame that names no model is a decode failure, settled by the [failure policy](../failure-policy.md).
A set mounted under a codec without these impls, JSON for one, does not compile.
A broker crate may ship the codec for its own registry.

The responses to a request can be such a set too: see how a [`Requester`](../publishing/publishers/request-reply/several-responses.md) handler names the codec.
