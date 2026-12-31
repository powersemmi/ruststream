---
sidebar_position: 10
title: Requests
description: "A test sees both sides of a request: the handler that sends it, the subscriber that responds, and what happens when nobody does."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Requests

A test sees both sides of a request: the handler that sends it, the subscriber that responds, and what happens when nobody does.

A request a handler sends through a [`Requester`](../../subscribers/publishing/publishers/request-reply/index.md) slot goes to the subscriber mounted on its name, like any message, and the response comes back to the waiting handler.
Both run in one [`TestApp`](api:ruststream::testing::TestApp), on the production app and the in-process form of its broker.
The request is in the [record](./records/subscriber.md) of that subscriber, and in the record of the [slot](./records/out.md) it left through.
A request is also a message a test may publish: the responding handler then replies to the name of its mount site, because a published request names no address.

A request without a response is work in progress: a publish and [`settle`](./driving/settle.md) return once its response is read, it is dropped or its time is out.
The time of a request runs on the clock of the test.
Under `#[tokio::test(start_paused = true)]` the clock moves by itself once nothing of the app can run, so a request nobody responds to times out at once, and one a subscriber is about to respond to does not.
[`advance`](./driving/advance.md) moves the clock to the end of the request's time in the same way.

## Example

The request reaches the subscriber, and the response reaches the requester.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_requests.rs#both_sides"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_requests.rs#both_sides"
```

</TabItem>
</Tabs>

The handler that responds, on its own.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_requests.rs#response"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_requests.rs#response"
```

</TabItem>
</Tabs>

The responding service is down.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_requests.rs#nobody"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_requests.rs#nobody"
```

</TabItem>
</Tabs>

When a test needs the response, a [stand-in](./stand-ins.md) responds in its place.
