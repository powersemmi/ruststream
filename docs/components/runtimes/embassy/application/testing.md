---
sidebar_position: 8
title: Testing an embedded app
description: "TestApp runs a device service's EmbeddedApp on the host, with every broker in process and the clock in the test's hands."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Testing an embedded app

[`TestApp`](api:ruststream::testing::embedded::TestApp) runs a device service's `EmbeddedApp` on the host, with every broker in process and the clock in the test's hands.

The test hands the app function its brokers, then drives the app with [`broker`](../../../application/testing/driving/broker.md), [`settle`](../../../application/testing/driving/settle.md), [`advance`](../../../application/testing/driving/advance.md) and `shutdown`, in a plain `#[test]` that blocks on one future.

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

[`tb.out::<M>()`](../../../application/testing/records/out.md) opens the record of the `Out` slot marked `M`.
A slot publish is also recorded on its destination, where [`published::<T>(name)`](../../../application/testing/records/published.md) sees it.

## Hooks

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/embedded/app.rs#on-publish"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/embedded/manual.rs#on-publish"
```

</TabItem>
</Tabs>

[`on_call`](../../../application/testing/hooks/on-call.md) and [`on_publish`](../../../application/testing/hooks/on-publish.md) take the same async closures as on tokio.
The step that drives the app polls a hook beside the app.
A panic inside a hook, a failed assertion included, fails that step.

## Other dependencies

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/testing/tests/embedded/app.rs#other-dependencies"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/testing/tests/embedded/manual.rs#other-dependencies"
```

</TabItem>
</Tabs>

The app function takes dependencies as a parameter, such as the `limits` of `tank(bus, limits)`.
A test hands it its own, as on [tokio](../../../application/testing/starting-and-stopping/other-dependencies.md).

## A build without a heap

The allocator of the test binary, and a test of a [retry](../subscribers/messages/retry-after.md) on the mock clock:

```rust reference="crates/ruststream/tests/doc_device.rs#allocator"
```

```rust reference="crates/ruststream/tests/doc_device.rs#test"
```

Without the framework's `alloc` feature the same `TestApp` drives the fixed form of the app.
With `assert_no_alloc::AllocDisabler` as the global allocator, a test fails on an allocation the framework makes.

The service's state holds no heap type either, such as a `static` counter in place of an `Rc`: the app drops its state inside a poll.

## The clock

The clock starts at zero and moves when the test moves it.
`start` and `shutdown` also move it, so a startup or a handler or hook that waits on a timer can finish.
A hook that waits on the clock finishes once the test advances it.

Work that nothing wakes makes `start` or `shutdown` return `TestError::Stalled`.

## What a test build needs

One `TestApp` runs at a time in a process: a second test waits for the first, and a second `TestApp` on the same thread panics.

[`TestApp::with`](api:ruststream::testing::embedded::TestApp::with) starts the app beside [stand-ins](../../../application/testing/stand-ins.md).
Each stand-in takes one of its broker's subscriptions, so the bus needs room for the app's and the test's.

embassy-time's `mock-driver` cannot be on beside the harness, because a build links only one clock driver.

Every broker the app registers needs the in-process mode, `InProcess`, or the test build fails.
