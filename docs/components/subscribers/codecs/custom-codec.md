---
sidebar_position: 4
title: Codec
description: "A codec of your own implements the Codec trait over any serde format and mounts wherever a built-in codec does."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Codec

A codec of your own implements the [`Codec`](api:ruststream::codec::Codec) trait over any serde format and mounts wherever a built-in codec does.

The trait has three required methods: `encode` writes a value into a new buffer, `decode` reads a value from the delivery's bytes, and `frame` reads what the codec knows about a payload before it decodes.
[`encode_into`](api:ruststream::codec::Codec::encode_into) writes into a buffer the caller passes.
The publish path calls it for a broker that only reads the payload, and inside a dispatch loop that buffer is reused, so a codec that implements it allocates nothing per publish.
Its default encodes into a buffer of its own and copies.
Both sides return a [`CodecError`](api:ruststream::codec::CodecError): the format's error goes in `CodecError::Decode` or `CodecError::Encode` as the source.
`CONTENT_TYPE` is the media type the generated AsyncAPI document reports.
Every codec declares a frame: `type Frame<'a>` is what `frame` returns.
A codec that reads none writes `type Frame<'a> = ();` and a `frame` that returns `Ok(())`.
A codec whose frame names records, such as a schema-registry codec that resolves a schema id, implements [`FrameNames`](api:ruststream::codec::FrameNames) for the models it can tell apart, and a [message set](../message-sets/by-codec.md) with `#[in_messages(by_codec)]` picks its variant through it.

A codec generic over another composes with it: the inner codec decides the format, and the wrapper changes the bytes around it, such as a version byte in front.
Both methods are synchronous, so a codec can only use what it holds and the bytes at hand.
Work that needs I/O, such as a schema registry lookup, goes around the codec: in the broker's delivery path on the way in, and on the way out in a [publish layer](../middleware/publish-layer/index.md), a [`BarePublishLayer`](api:ruststream::runtime::BarePublishLayer) where it rewrites the payload alone.

The example writes MessagePack with field names: a struct travels as a map, the form a peer in a dynamic language reads, where the built-in [MessagePack](./msgpack.md) codec writes an array.
It uses `rmp-serde`, the crate behind the `msgpack` feature.

## Example

The example builds with `msgpack` as the only codec feature:

```text
cargo test --example custom_codec --no-default-features --features tokio,testing,macros,memory,msgpack
```

{/* single-form: a Codec impl is plain Rust; the macros do not write one */}
```rust reference="crates/ruststream/examples/custom_codec.rs#codec"
```

The codec mounts at the scope and at the reply position, like a built-in one.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/custom_codec.rs#mount"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/custom_codec.rs#mount"
```

</TabItem>
</Tabs>
