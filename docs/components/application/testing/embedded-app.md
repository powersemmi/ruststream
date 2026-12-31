---
sidebar_position: 8
title: Testing an embedded app
description: "TestApp runs a device service's EmbeddedApp on the host: Out slot records, hooks in the test's own future, and dependencies the test hands in."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Testing an embedded app

`testing::embedded::TestApp` runs a device service's `EmbeddedApp` on the host, with every broker connected in process and the clock the app reads in the test's hands.
The test hands the app function its brokers, as the device's task does, and drives the app with the same calls a tokio test makes: [`broker`](./driving/broker.md), [`settle`](./driving/settle.md), [`advance`](./driving/advance.md) and `shutdown`.
The app runs inside the test's own future, so a test is a plain `#[test]` that blocks on one future, and one `TestApp` runs at a time in a process.
`embedded::TestApp::with` starts it beside [stand-ins](./stand-ins.md) that respond in place of other services.
Each stand-in takes one of the subscriptions its broker has room for, so the bus needs room for the app's and the test's.

The harness is the test build's embassy-time driver: the clock starts at zero and moves only when the test moves it.
embassy-time's own `mock-driver` is a second driver of the same clock, and a build links only one of the two.

With the `testing` feature on, every broker an embedded app registers implements the in-process mode, `InProcess`.
An app that registers a broker without it does not build in a test build.

`embedded::TestApp::start` returns once the app is running.
A broker that waits on the clock to connect, or a subscription that waits to open, is waited for: the clock moves from one armed deadline to the next, and a startup nothing wakes returns `TestError::Stalled`.

`shutdown` lets the work the app holds run to its end: the clock moves from one armed deadline to the next until the app has stopped.
A handler or a hook that waits on a timer finishes, the shutdown hooks run and every broker shuts down.
Work that waits on something nothing wakes makes `shutdown` return `TestError::Stalled`, and an app that stopped on its own error returns it as `TestError::Failed`.

## What the harness adds

### Out slot records

`tb.out::<M>()` opens the record of the `Out` slot marked `M`: every message a handler sent through it, with its destination and headers.
It reads the same way as on tokio, as the [`out`](./records/out.md) page describes.
A slot publish is also recorded on its destination, so [`published::<T>(name)`](./records/published.md) on the broker it went to sees it.

### Hooks

[`on_call`](./hooks/on-call.md) and [`on_publish`](./hooks/on-publish.md) take the same async closures as on tokio.
A hook runs inside the test's own future: the dispatch that recorded the event waits for it, and the step that drives the app polls it beside the app.
A hook runs on the test's own thread, and a hook that waits on the clock finishes once the test advances it or shuts the app down.
A hook on a destination the test itself publishes to runs in that publish, up to where it waits on the clock.
A panic inside a hook, a failed assertion included, fails the publish, `settle`, `advance` or `shutdown` that ran it.

### Other dependencies

The app function takes its dependencies as a parameter, such as the `limits` of `tank(bus, limits)` in the example.
The device hands it its own, a value read from its flash or a driver of its hardware, and a test hands it others.
`TestApp::start` runs the same app with either, as on [tokio](./starting-and-stopping/other-dependencies.md).

### A build without a heap

The harness follows the build: without the framework's `alloc` feature the same `TestApp` drives the fixed form of the app, with `FixedHeaders`, slice codecs, the continuation room and the board's `static` bus.
A test binary can install `assert_no_alloc::AllocDisabler` as its global allocator, and the harness arms it around every poll of the app, so a test fails on an allocation the framework makes.
The harness's own bookkeeping, a call record or a settlement note, runs where the allocator lets it through.

The state of a service in this build holds no heap type either: a `static` counter replaces an `Rc`, because the app drops its state inside a poll.

## Example

### Out slot records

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

### Hooks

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

### Other dependencies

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

### A build without a heap

The allocator the test binary installs, and a test of a retry on the mock clock against the service of the [Embedded runtime](../embedded-runtime/index.md) page:

```rust reference="crates/ruststream/tests/doc_device.rs#allocator"
```

```rust reference="crates/ruststream/tests/doc_device.rs#test"
```
