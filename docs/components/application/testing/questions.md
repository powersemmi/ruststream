---
sidebar_position: 10
title: Questions
description: "A test sees both sides of a question: the handler that asks, the subscriber that answers, and what happens when nobody does."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Questions

A test sees both sides of a question: the handler that asks, the subscriber that answers, and what happens when nobody does.

A question a handler asks through a [`Requester`](../../subscribers/publishing/publishers/request-reply.md) slot goes to the subscriber mounted on its name, like any message, and the answer comes back to the waiting handler.
Both run in one [`TestApp`](api:ruststream::testing::TestApp), on the production app and the in-process form of its broker.
The question is in the [record](./records/subscriber.md) of that subscriber, and in the record of the [slot](./records/out.md) it left through.
A question is also a message a test may publish: the handler that answers it then replies to the name of its mount site, because a published question names no address.

A question without an answer is work in progress: a publish and [`settle`](./driving/settle.md) return once it is answered, dropped or out of time.
The time of a question runs on the clock of the test.
Under `#[tokio::test(start_paused = true)]` the clock moves by itself once nothing of the app can run, so a question nobody answers times out at once, and one a subscriber is about to answer does not.
[`advance`](./driving/advance.md) moves the clock to the end of the question's time in the same way.

## Example

The question reaches the subscriber, and the answer reaches the handler that asked.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_questions.rs#both_sides"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_questions.rs#both_sides"
```

</TabItem>
</Tabs>

The handler that answers, on its own.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_questions.rs#answer"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_questions.rs#answer"
```

</TabItem>
</Tabs>

The service that answers is down.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_questions.rs#nobody"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_questions.rs#nobody"
```

</TabItem>
</Tabs>
