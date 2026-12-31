---
sidebar_position: 11
title: Stand-ins
description: "A stand-in is a subscriber of the test's own that takes the place of another service: it responds to the app's requests and receives what it publishes."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Stand-ins

A stand-in is a subscriber of the test's own that takes the place of another service: it responds to the app's requests and receives what it publishes.

[`TestApp::with`](api:ruststream::testing::TestApp::with) starts the app with the [stand-ins](api:ruststream::testing::StandIns) its closure mounts on the app's brokers.
A stand-in is a subscription like any other: its [record](./records/subscriber.md), [`settle`](./driving/settle.md) and [`advance`](./driving/advance.md) see it.
`stand_ins.broker::<B>()` names the app's broker by its type, and the calls below chain on it.

- [`respond`](api:ruststream::testing::BrokerStandIns::respond) sends what its closure returns to the address the request names, as [`ToRequester`](../../subscribers/publishing/transforms/to-requester.md) does. A message that names no address is acknowledged and gets no response. The response type derives `Outgoing` with no name of its own.
- [`receive`](api:ruststream::testing::BrokerStandIns::receive) settles a message as its closure says.
- [`include`](api:ruststream::testing::BrokerStandIns::include) mounts an ordinary handler or a whole chain. It is for a delay, a transform, a publish of its own, another codec or a view that borrows from the payload.

The closures of `respond` and `receive` are not `async`: they take the decoded message, an [`InMessages` enum](../../subscribers/message-sets/index.md) included.
A descriptor of the broker can take the place of a name.

A stand-in is open before the `after_startup` hooks run.
The app stays as it is: its layers do not wrap the stand-ins, and its `AsyncAPI` document does not name them.
Naming a broker the app does not register exactly once fails the start with [`TestError::StandInBroker`](api:ruststream::testing::TestError).

On a tokio service, [`TestApp::with_live`](api:ruststream::testing::TestApp::with_live) runs the same stand-ins against running brokers, so one test body runs in both modes.
There a stand-in is a real subscription.
On a broker where subscribers of one group share the messages, its descriptor names a group of its own.
In one group the two share the messages, and a publish may fail with `TestError::NotSettled`, because the server picks the receiver.

## Example

The order is priced with the quote of the stand-in, and another stand-in receives the priced order.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_stand_ins.rs#respond"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_stand_ins.rs#respond"
```

</TabItem>
</Tabs>

A stand-in receives what `after_startup` publishes.
In process, the test reads it after [`settle`](./driving/settle.md) returns.
Against a running broker `settle` waits for what the test published, and a startup message may arrive later.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_stand_ins.rs#startup"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_stand_ins.rs#startup"
```

</TabItem>
</Tabs>

A stand-in that waits is a handler, mounted with `include`.
Here the handler `sleep`s for a second before it responds, and stands above the test in the file.
The paused clock of the test passes that second.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_stand_ins.rs#include"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_stand_ins.rs#include"
```

</TabItem>
</Tabs>

One test body runs in process and against running brokers.
`MemoryBroker` needs no server, so both tests run anywhere.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_stand_ins.rs#both_modes"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_stand_ins.rs#both_modes"
```

</TabItem>
</Tabs>

## Two brokers of one type

[`stand_ins.broker_named::<B>(label)`](api:ruststream::testing::StandIns::broker_named) picks one of them by the label [`with_broker_labeled`](api:ruststream::runtime::RustStream::with_broker_labeled) gave it.
The test app reads it with [`broker_named`](./driving/broker-named.md) under the same label.
A label the app does not give, or one it gives a broker of another type, fails the start with [`TestError::StandInLabel`](api:ruststream::testing::TestError).
Here each region has a pricing service of its own, and the app of the test stands above it in the file.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_stand_ins.rs#labels"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_stand_ins.rs#labels"
```

</TabItem>
</Tabs>
