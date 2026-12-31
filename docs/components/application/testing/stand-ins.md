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

## Example

The order is priced with the quote of one stand-in, and another receives the priced order.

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

`stand_ins.broker::<B>()` names the app's broker by its type, and a broker's descriptor can take the place of a name.

[`respond`](api:ruststream::testing::BrokerStandIns::respond) sends what its closure returns to the address the request names.
A message that names no address is acknowledged and gets no response.
The response type derives `Outgoing` with no name of its own.

A stand-in is a subscription like any other: its [record](./records/subscriber.md), [`settle`](./driving/settle.md) and [`advance`](./driving/advance.md) see it.
Naming a broker the app does not register exactly once fails the start with [`TestError::StandInBroker`](api:ruststream::testing::TestError).

## Receive

[`receive`](api:ruststream::testing::BrokerStandIns::receive) settles a message as its closure says.
It also gets what `after_startup` publishes.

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

In process, the test reads that message after `settle` returns.
Against a running broker it may arrive later.

The closures of `respond` and `receive` are not `async`: they take the decoded message, an [`InMessages` enum](../../subscribers/message-sets/index.md) included.

## A handler of your own

A stand-in that waits, publishes by itself or borrows from the payload is a handler mounted with [`include`](api:ruststream::testing::BrokerStandIns::include).
Here it sleeps for a second before it responds, and the paused clock of the test passes that second.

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

## Both modes

One test body runs in process and, with [`TestApp::with_live`](api:ruststream::testing::TestApp::with_live) on a tokio service, against running brokers.
There a stand-in is a real subscription.

On a broker where subscribers of one group share the messages, give it a group of its own.
In one group a publish may fail with `TestError::NotSettled`, because the server picks the receiver.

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

[`stand_ins.broker_named::<B>(label)`](api:ruststream::testing::StandIns::broker_named) picks one by the label [`with_broker_labeled`](api:ruststream::runtime::RustStream::with_broker_labeled) gave it.
A label the app does not give fails the start with [`TestError::StandInLabel`](api:ruststream::testing::TestError).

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
