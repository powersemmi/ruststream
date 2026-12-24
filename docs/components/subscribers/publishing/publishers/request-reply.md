---
sidebar_position: 4
title: Requester
description: "Requester lets a handler ask a question and get the answer another service returns, on a broker that brings answers back to the one who asked."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Requester

[`Requester`](api:ruststream::Requester) lets a handler ask a question and get the answer another service returns, on a broker that brings answers back to the one who asked.

NATS-style brokers bring answers back, and the memory broker does too; Kafka and classic queues do not offer this capability.
A question is a message type that names its answer: `#[outgoing(name = "quotes.ask", response = Quote)]`.
A handler bounds its slot `Out<impl Requester, Marker>`, and the mount site binds the broker's request policy, which its prelude names `Request`.

The [builder](../publish-builder.md) then ends in `.request()`.
`request().response().await` sends the question and returns the answer.
`request().await` sends the question and returns the [sent question](api:ruststream::runtime::SentRequest), whose `response()` waits for the answer.
An answer that comes in between waits in the sent question, and dropping the sent question gives the answer up.
The question leaves as a publish does, through the slot's codec, [transforms](../transforms/publish-transform.md) and [publish layers](../../middleware/publish-layer.md), and the same codec decodes the answer.
Where the other service answers in another format, the mount site names its codec beside the slot's own: [`.response_codec(codec)`](api:ruststream::runtime::RouterWith::response_codec).
The framework settles the answer.

The policy says how long a question waits, and [`.timeout(..)`](api:ruststream::runtime::PublishBuilder::timeout) before `.request()` changes it for one question.
The time counts from the sending.
[`RequestError`](api:ruststream::runtime::RequestError) says which step failed: `NotSent`, `TimedOut`, `Failed` when the broker failed while the question waited, or `Decode`.

The answer is read by the rules of a handler's [input](../../index.md): a `serde` type, a type that reads its own bytes, or a [message set](../../message-sets.md) where there are several answers.

What reads an answer is the first of these that is named:

1. the codec of the question, `.request().codec(codec)`, which the [sent question](api:ruststream::runtime::SentRequest::codec) takes too;
2. the codec of the mount site, `.response_codec(codec)`;
3. the codec that encoded the question: `.with_codec(codec)` at the call, or the slot's.

A codec named after `.request()` is for the one answer that differs, and the generated document keeps reporting the codec of the mount site for it.
A type that reads its own bytes asks no codec, so naming one for it at the call does not compile.

A handler leaves the codec of its answers to the mount site, unless the answer is a [set](../../message-sets.md) declared with `by_codec`, whose variants the codec tells apart.
Such a handler names the codec in the type of its slot, `Out<impl Requester<Registry>, Marker>`, or `ResponseCodec = Registry` on its [`OutEntry`](api:ruststream::runtime::OutEntry::ResponseCodec) in the manual form.
A mount site that reads the answers with another codec then does not compile.

The service that answers is an ordinary [reply](../replies.md) handler with the [`ToRequester`](../transforms/to-requester.md) transform.
The [testing page](../../../application/testing/questions.md) shows how a test sees both sides, and the generated document lists the answer as the [reply](../../../asyncapi/reports/questions.md) of the question.

## Example

The question names the type of its answer.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/requester.rs#question"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/requester.rs#question"
```

</TabItem>
</Tabs>

The handler asks for a price, then publishes the priced order through the same slot.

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
The service that answers may be another one; here it is a handler of the same app.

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

A handler goes on with its work while the answer is on its way.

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

A question with several answers names a message set.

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

The service that answers writes CBOR, and the mount site says so.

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

One question names the codec of its own answer.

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

The codec tells the answers apart, and the handler names it in the type of its slot.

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
