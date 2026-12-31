---
sidebar_position: 2
title: Your own telemetry
description: "A service records its own instruments through the global meter, and they go out with the dispatch metrics."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Your own telemetry

A service records its own instruments through the global meter, and they go out with the dispatch metrics.

Build them from `opentelemetry::global::meter` after `start`: an instrument built before it records nothing.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/otel_export.rs#business_metric"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/otel_export.rs#business_metric"
```

</TabItem>
</Tabs>

The app of [Export](./index.md#example) builds `OrderMetrics` in `on_startup`, right after `start`, and shares it as [state](../../application/state/index.md).

## A tracing subscriber of your own

With the bridge on, `start` fails when the service has already installed a `tracing` subscriber of its own, and the service does not start.
Turn the bridge off with [`tracing_bridge(false)`](api:ruststream::otel::export::OtelBuilder::tracing_bridge) and add it to your own stack.

## Exporters of your own

[`attach`](api:ruststream::otel::export::OtelBuilder::attach) takes providers built by the caller, such as an exporter of your own, or an in-memory one in a test.
`start` then installs no globals, so `global::meter` reaches these providers only once you install them yourself.
