---
sidebar_position: 3
title: Other dependencies
description: "The app function takes its dependencies as a parameter: main hands it the production ones, a test its own, and TestApp::start runs the same app with either."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Other dependencies

The app function takes its dependencies as a parameter: `main` hands it the production ones, a test hands it its own, and [`TestApp::start`](api:ruststream::testing::TestApp::start) runs the same app with either.

A dependency that a test replaces with a fake sits behind a port, a trait of the service.
The app function and the handler are generic over the port, as [Static ports](../../state/static-ports.md) describes.
The fake is a type of its own, written in the test, and the production type holds no test code.
A dependency that is another value of the same type, such as a limit or a record the test reads afterwards, needs no type parameter.

A publisher the state holds comes from the app's own broker while the app function builds the app, so what the handler publishes reaches the bus the assertions read.
`MemoryBroker`, as in the example, hands one out before it connects.
With a broker whose publisher exists only once connected, the app function or the test takes a token before the start with [`bindable()`](api:ruststream::Broker::bindable) and `bind(policy)`, and the test turns it into a publisher with `live()` after [`TestApp::start`](api:ruststream::testing::TestApp::start).
`live()` does not wait: until the app has connected the broker it returns an error, so on an app that never started it fails at once.
`on_startup` runs in a test as it does in production, so work that reaches outside the service sits behind the port.

In the example the service prices orders from a catalog, which the production app loads from a catalog service at startup.
The test hands `app` a `FixedCatalog` of its own that already holds the prices.
The port, the production catalog and `app` are above the test in the same file.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/testing_starting.rs#other-dependencies"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/testing_starting.rs#other-dependencies"
```

</TabItem>
</Tabs>

## `with_state` is deprecated

[`TestApp::with_state`](api:ruststream::testing::TestApp::with_state), which starts an app with a state the test builds in place of `on_startup`, is deprecated since 0.8.2.
In its place, make what the test replaces a parameter of the app function and start the app with `TestApp::start(app(deps))`.
