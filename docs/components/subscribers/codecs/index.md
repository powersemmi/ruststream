---
description: "A codec turns a payload into a message type and back; it is a compile-time type, chosen at the mount site, and JSON is the default."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Codecs

A codec turns a payload into a message type and back; it is a compile-time type, chosen at the mount site, and JSON is the default.

A [`Codec`](api:ruststream::codec::Codec) belongs to the mounting, not to the message type.
So one type can arrive in JSON on one subscription and in CBOR on another.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/codecs.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/codecs.rs#app"
```

</TabItem>
</Tabs>

## Which codec decodes

A handler decodes with the codec of the most specific level that names one:

| Level | Macros | Manual |
|---|---|---|
| router or registration | [`Router::new().with_codec(codec)`](api:ruststream::runtime::Router::with_codec)`.include(def)` | `subscriber(..).codec(codec)` |
| scope | [`with_broker_codec(broker, codec, \|b\| ..)`](api:ruststream::runtime::RustStream::with_broker_codec) | the same |
| default | [`DefaultCodec`](api:ruststream::codec::DefaultCodec) | the same |

`DefaultCodec` is the first enabled of the `json`, `cbor` and `msgpack` features, in that order.
Features add up, so enabling a codec of higher priority beside another changes the default.
A mounting that names its codec keeps it.

The embedded runtime without `alloc` has [slice codecs](./slice-codecs.md) and a default of its own.

## The publish side

A reply takes the default codec unless `.out_reply(policy).codec(codec)` names another.

An `Out` slot takes `.out(marker, policy).codec(codec)`, else the codec of its router or scope.

A single publish takes `.with_codec(codec)` on the builder.

## A payload that does not decode

It never reaches the body.
The subscriber's `on_failure(decode = ..)` [policy](../failure-policy.md) settles it, a drop by default.

A type that carries its own bytes skips the codec: [Protobuf](./protobuf.md) and the [byte lanes](./bytes.md) need no codec feature.
