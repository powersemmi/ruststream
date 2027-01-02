---
sidebar_position: 8
title: Testing an embedded app
description: "TestApp runs a device service's EmbeddedApp on the host, with every broker in process and the clock in the test's hands."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Testing an embedded app

The embedded [`TestApp`](api:ruststream::testing::embedded::TestApp) runs a device service on the host, in a plain `#[test]` that blocks on one future.

[Testing](../../../application/testing/index.md) describes the harness on tokio.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/embedded/app.rs#out"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/embedded/manual.rs#out"
```

</TabItem>
</Tabs>

The test drives the app through [`tb.broker::<B>()`](../../../application/testing/driving/broker.md).
[`settle`](../../../application/testing/driving/settle.md) also drives continuations.
A panic in a handler is caught by the harness, and aborts on a device.

## Hooks

[`on_call`](../../../application/testing/hooks/on-call.md) and [`on_publish`](../../../application/testing/hooks/on-publish.md) take the same async closures as on tokio.
A panic inside a hook fails the step that ran it.

## Other dependencies

The app function takes dependencies as parameters, and a test hands it its own, as on [tokio](../../../application/testing/starting-and-stopping/other-dependencies.md).

## A build without a heap

The allocator of the test binary, and a test of a [retry](../subscribers/messages/retry-after.md):

```rust reference="crates/ruststream/tests/doc_device.rs#allocator"
```

```rust reference="crates/ruststream/tests/doc_device.rs#test"
```

Without `alloc` the same `TestApp` drives the fixed form of the app.
With `assert_no_alloc::AllocDisabler` as the global allocator, a test fails on an allocation the framework makes.

The state holds no heap type either: the app drops it inside a poll.

## The clock

The test's clock starts at zero.
`start` moves it while a broker connects or a subscription opens, and `shutdown` moves it until the app has stopped.
An `after_startup` hook that waits on the clock finishes on [`advance`](../../../application/testing/driving/advance.md) or `shutdown`.
Work that nothing wakes makes `start` or `shutdown` return `TestError::Stalled`.

## What a test build needs

One `TestApp` runs at a time in a process.
A second test waits for the first, and a second `TestApp` on the same thread panics.

[`TestApp::with`](api:ruststream::testing::embedded::TestApp::with) starts the app beside [stand-ins](../../../application/testing/stand-ins.md).
Each stand-in takes one of its broker's subscriptions, so the bus needs room for both.

Leave embassy-time's `mock-driver` off: a build links one clock driver.

Every registered broker needs the `InProcess` mode.
