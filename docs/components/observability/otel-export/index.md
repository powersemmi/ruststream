---
description: "Otel sends the service's spans and metrics to an OpenTelemetry collector over OTLP, the dispatch metrics included."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Export

[`Otel`](api:ruststream::otel::export::Otel) sends the service's spans and metrics to an OpenTelemetry collector over OTLP, the dispatch metrics included.

The app configures it while it is built, starts it in [`on_startup`](../../application/lifecycle.md) and flushes it in `after_shutdown`.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/otel_export.rs#main"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/otel_export.rs#main"
```

</TabItem>
</Tabs>

The service takes both layers, starts the export and builds its own instrument at startup, keeps the running export in its state, and flushes it after shutdown.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/otel_export.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/otel_export.rs#app"
```

</TabItem>
</Tabs>

The example exports to a collector on `localhost:4317`; without one, the exporter retries in the background and the service keeps working:

```text
cargo run --example otel_export --features testing,macros,memory,json,otel -- run
```

## Start and flush

[`build`](api:ruststream::otel::export::OtelBuilder::build) does no I/O, so the app takes its layers while it is built.
The OTLP exporter needs the running Tokio runtime, so [`start`](api:ruststream::otel::export::Otel::start) runs in `on_startup`, before the brokers connect.
It returns a [`RunningOtel`](api:ruststream::otel::export::RunningOtel), which the app keeps in its [state](../../application/state/index.md).

Spans and metric points are batched in the background.
[`shutdown`](api:ruststream::otel::export::RunningOtel::shutdown) flushes them once the brokers have stopped.
Without it, the points still buffered when the process exits are lost.

A hand-written `#[tokio::main]` is already inside the runtime, so it builds and starts at once with [`init`](api:ruststream::otel::export::OtelBuilder::init); the `RunningOtel` it returns hands out the layers.

## Settings

[`Otel::builder`](api:ruststream::otel::export::Otel::builder) takes the `service.name`, the OTLP endpoint, the `messaging.system` the dispatch metrics carry, and extra resource attributes such as the environment.
An endpoint left unset comes from the standard `OTEL_EXPORTER_OTLP_*` environment, `http://localhost:4317` by default.

## Traces and logs

`start` installs a `tracing` subscriber that bridges spans into the tracer, so the spans of [Propagation](../otel-propagation.md) are exported with no further wiring.
With the `logging` feature, the bridge and the [console logger](../logging/console.md) the generated `main` installs share one subscriber, in either order, and the log filter applies to the exported spans.
A service with a subscriber of its own turns the bridge off, or `start` fails: see [Your own telemetry](./own-telemetry.md).

## Dashboard and metrics

[`ruststream-grafana`](https://github.com/powersemmi/ruststream-grafana) holds a Grafana dashboard over the dispatch instruments.

Read [Dispatch metrics](./dispatch-metrics.md) to learn what the two layers record and where to put them.

Read [Your own telemetry](./own-telemetry.md) to record instruments of the service, or to bring a subscriber or exporters of your own.
