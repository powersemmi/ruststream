---
sidebar_position: 1
title: Response codec
description: "A codec named for the responses reads them where they come in another format than the request."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Response codec

A codec named for the responses reads them where they come in another format than the request.

Take it when the responding service writes another format than the one your requests leave in.

## Example

The responder writes CBOR, and the mount site says so with [`.response_codec(codec)`](api:ruststream::runtime::RouterWith::response_codec), beside the slot's own codec.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/response_codec.rs#mount"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/response_codec.rs#mount"
```

</TabItem>
</Tabs>

One request names the codec of its own response.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/response_codec.rs#call"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/response_codec.rs#call"
```

</TabItem>
</Tabs>

## Which codec reads a response

The first of these that is named reads it:

1. the codec of the request, `.request().codec(codec)`, which the [sent request](api:ruststream::runtime::SentRequest::codec) takes too;
2. the codec of the mount site, `.response_codec(codec)`;
3. the codec that encoded the request: `.with_codec(codec)` at the call, or the slot's.

A codec named after `.request()` is for the one response that differs, and the generated document keeps reporting the codec of the mount site for it.
