---
sidebar_position: 6
title: settle
description: "TestApp::settle drives a reaction the test started without the harness to a standstill, without publishing anything new."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# settle

[`TestApp::settle`](api:ruststream::testing::TestApp::settle) drives a reaction the test started without the harness to a standstill, without publishing anything new.

A [publish](./publish.md) through the harness settles for you; `settle` is for input that arrived some other way, such as a bare publisher of the broker.
A batch handler needs it: each harness publish settles alone, so the batch it reaches holds one message.
Two messages sent through a bare publisher wait together, and `settle` delivers them as one batch, which [`assert_batch_sizes`](../subscriber-assertions/assert-batch-sizes.md) reads back.
In process `settle` waits until the transports report nothing in flight.
In live mode it waits until every subscription has handled what the harness saw published to it, up to the deadline of `start_live`.
Messages are told apart by their bodies, so a repeated or a redelivered message does not stand for one still on its way; equal bodies on one subscription are interchangeable.
Where a body changes on the way (another envelope, a schema registry) or a message of someone else came, a settle may take a second longer: a delivery with a body the test did not publish may be the missing one, and only after a second of quiet does the count of deliveries decide.
It waits for a requeued delivery too; a broker that has not handed one back after a second of quiet is taken to have dropped it, and `settle` returns.
A deadline that ends that second early fails with `TestError::NotSettled`, as does a service that retries without a limit.
A task that keeps itself runnable never lets the app go idle; on the paused clock the harness lets time pass meanwhile and `settle` fails with [`TestError::KeptRunning`](api:ruststream::testing::TestError).
[`advance`](./advance.md) settles after a delay has passed.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_driving.rs#settle"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_driving.rs#settle"
```

</TabItem>
</Tabs>
