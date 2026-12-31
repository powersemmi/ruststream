---
sidebar_position: 4
title: Requester
description: "Requester lets a handler send a request and get the response another service returns, on a broker that brings responses back to the requester."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Requester

[`Requester`](api:ruststream::Requester) lets a handler send a request and get the response another service returns, on a broker that brings responses back to the requester.

NATS-style brokers bring responses back, and the memory broker does too; Kafka and classic queues do not offer this capability.
A request is a message type that names its response: `#[outgoing(name = "quotes.request", response = Quote)]`.
A handler bounds its slot `Out<impl Requester, Marker>`, and the mount site binds the broker's request policy, which its prelude names `Request`.

The [builder](../publish-builder.md) then ends in `.request()`.
`request().response().await` sends the request and returns the response.
`request().await` sends the request and returns the [sent request](api:ruststream::runtime::SentRequest), whose `response()` waits for the response.
A response that comes in between waits in the sent request, and dropping the sent request gives the response up.
The request leaves as a publish does, through the slot's codec, [transforms](../transforms/publish-transform.md) and [publish layers](../../middleware/publish-layer.md), and the same codec decodes the response.
Where the other service responds in another format, the mount site names its codec beside the slot's own: [`.response_codec(codec)`](api:ruststream::runtime::RouterWith::response_codec).
The framework settles the response.

The policy says how long a request waits, and [`.timeout(..)`](api:ruststream::runtime::PublishBuilder::timeout) before `.request()` changes it for one request.
The time counts from the sending.
[`RequestError`](api:ruststream::runtime::RequestError) says which step failed: `NotSent`, `TimedOut`, `Failed` when the broker failed before the response came, or `Decode`.
After `Failed` and `TimedOut` the request may have reached the other service, so a retry may ask it twice.

The response is read by the rules of a handler's [input](../../index.md): a `serde` type, a type that reads its own bytes, or a [message set](../../message-sets/index.md) where there are several responses.

What reads a response is the first of these that is named:

1. the codec of the request, `.request().codec(codec)`, which the [sent request](api:ruststream::runtime::SentRequest::codec) takes too;
2. the codec of the mount site, `.response_codec(codec)`;
3. the codec that encoded the request: `.with_codec(codec)` at the call, or the slot's.

A codec named after `.request()` is for the one response that differs, and the generated document keeps reporting the codec of the mount site for it.
A type that reads its own bytes takes no codec, so naming one for it at the call does not compile.

A handler leaves the codec of its responses to the mount site, unless the response is a [set](../../message-sets/by-codec.md) declared with `by_codec`, whose variants the codec tells apart.
Such a handler names the codec in the type of its slot, `Out<impl Requester<Registry>, Marker>`, or `ResponseCodec = Registry` on its [`OutEntry`](api:ruststream::runtime::OutEntry::ResponseCodec) in the manual form.
A mount site that reads the responses with another codec then does not compile.

The responder is an ordinary [reply](../replies.md) handler with the [`ToRequester`](../transforms/to-requester.md) transform.
The [testing page](../../../application/testing/requests.md) shows how a test sees both sides, and the generated document lists the response as the [reply](../../../asyncapi/reports/requests.md) of the request.
Where another service responds, a test puts a [stand-in](../../../application/testing/stand-ins.md) in its place.

## Example

The request names the type of its response.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#request"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#request"
```

</TabItem>
</Tabs>

The handler requests a price, then publishes the priced order through the same slot.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#requester"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#requester"
```

</TabItem>
</Tabs>

The mount site binds the request policy.
The responder may be another service; here it is a handler of the same app.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#app"
```

</TabItem>
</Tabs>

A handler goes on with its work while the response is on its way.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#between"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#between"
```

</TabItem>
</Tabs>

A request with several responses names a message set.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#enum"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#enum"
```

</TabItem>
</Tabs>

The responder writes CBOR, and the mount site says so.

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

The codec tells the responses apart, and the handler names it in the type of its slot.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/response_codec.rs#by_codec"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/response_codec.rs#by_codec"
```

</TabItem>
</Tabs>
