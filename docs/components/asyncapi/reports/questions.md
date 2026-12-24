---
title: Questions in AsyncAPI
sidebar_label: Questions
sidebar_position: 7
description: "The answer to a question is the reply of the send operation that asks: the document lists every message that may come back."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Questions

The answer to a question is the `reply` of the `send` operation that asks: the document lists every message that may come back.

A type with `#[outgoing(response = ..)]` in a slot's `#[publishes(..)]` list is a question a [`Requester`](../../subscribers/publishing/publishers/request-reply.md) asks.
Its `send` operation carries a [`reply`](api:ruststream::asyncapi::OperationReply) object with the messages of the answer: one, or every variant of a [message set](./message-sets.md).
The answers have a channel of their own, named after the question's with `.response` behind it.
Its address is `null`, because the broker opens one with each question.
The reply's [`address`](api:ruststream::asyncapi::ReplyAddress) says where a client reads it, where the publish policy states it through [`PublishPolicy::reply_address_location`](api:ruststream::PublishPolicy::reply_address_location).
Each answer reports the media type of the codec the mount site reads it with, the one `.response_codec(..)` names or the slot's own, and a type that reads its own bytes reports none.
A codec named for one question at the call, `.request().codec(..)`, is the handler's own business and is not in the document.

Without the macros, [`OutgoingMessageMetadata::with_response`](api:ruststream::runtime::OutgoingMessageMetadata::with_response) lists the answers in [`OutSlot::outgoing`](api:ruststream::runtime::OutSlot::outgoing).
The example runs with `cargo test --example asyncapi_reports --features macros,memory,asyncapi`.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/asyncapi_reports.rs#question"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/asyncapi_reports.rs#question"
```

</TabItem>
</Tabs>
