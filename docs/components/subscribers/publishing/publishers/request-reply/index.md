---
description: "Requester lets a handler send a request and get the response another service returns, on a broker that brings responses back to the requester."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Requester

[`Requester`](api:ruststream::Requester) lets a handler send a request and get the response another service returns, on a broker that brings responses back to the requester.

The request type names its response, and the mount site binds the broker's request policy, which its prelude names `Request`.

## Example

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

The responder may be another service; here it is a handler of the same app.

NATS-style brokers bring responses back, and the memory broker does too; Kafka and classic queues do not offer this capability.

## Sending and waiting

A handler bounds its slot `Out<impl Requester, Marker>`, and the [builder](../../publish-builder.md) then ends in `.request()`.
`request().response().await` sends the request and returns the response.

`request().await` returns the [sent request](api:ruststream::runtime::SentRequest), whose `response()` waits for the response, so the handler goes on with its work in between.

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

A response that comes in between waits in the sent request.
Dropping the sent request gives the response up, and the request stays sent.

The request leaves as a publish does, through the slot's codec, [transforms](../../transforms/publish-transform.md) and [publish layers](../../../middleware/publish-layer/index.md), and the same codec decodes the response.
The response is read as a handler's [input](../../../index.md) is: a `serde` type, a type that reads its own bytes, or a [message set](../../../message-sets/index.md).

## When no response comes

The request policy says how long a request waits, and [`.timeout(..)`](api:ruststream::runtime::PublishBuilder::timeout) before `.request()` changes it for one request.
The time counts from the sending.

[`RequestError`](api:ruststream::runtime::RequestError) says which step failed:

| Error | What happened |
| --- | --- |
| `NotSent` | the request did not encode, or the broker did not take it |
| `TimedOut` | no response came in time |
| `Failed` | the broker failed before the response came |
| `Decode` | the response came and does not read as the response type |

After `Failed` and `TimedOut` the request may have reached the other service, so a retry may ask it twice.

## The other side

The responder is an ordinary [reply](../../replies.md) handler with the [`ToRequester`](../../transforms/to-requester.md) transform.
The [testing page](../../../../application/testing/requests.md) shows how a test sees both sides, and the generated document lists the response as the [reply](../../../../asyncapi/reports/requests.md) of the request.
Where another service responds, a test puts a [stand-in](../../../../application/testing/stand-ins.md) in its place.

Take a [response codec](./response-codec.md) when the response is in another format than the request.

Take [several responses](./several-responses.md) when the service answers with one of several messages.
