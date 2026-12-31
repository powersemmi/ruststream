---
sidebar_position: 5
title: Export
description: "Otel sends the service's spans and metrics to an OpenTelemetry collector over OTLP, the dispatch metrics included."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Export

[`Otel`](api:ruststream::otel::export::Otel) sends the service's spans and metrics to an OpenTelemetry collector over OTLP, the dispatch metrics included.

[`Otel::builder`](api:ruststream::otel::export::Otel::builder) starts an [`OtelBuilder`](api:ruststream::otel::export::OtelBuilder).
It takes the `service.name`, the OTLP endpoint, the `messaging.system` the dispatch metrics carry, and extra resource attributes such as the environment.
An endpoint left unset comes from the standard `OTEL_EXPORTER_OTLP_*` environment, `http://localhost:4317` by default.
[`build`](api:ruststream::otel::export::OtelBuilder::build) makes the [`Otel`](api:ruststream::otel::export::Otel) without any I/O, so the app takes its layers while it is built.
[`start`](api:ruststream::otel::export::Otel::start) consumes the `Otel`, builds the exporters and installs the tracer and meter providers as the process's globals.
It returns a [`RunningOtel`](api:ruststream::otel::export::RunningOtel), the running export, which the app keeps in its [state](../application/state/index.md).
The OTLP exporter needs the running Tokio runtime, so the app calls `start` from its [`on_startup`](../application/lifecycle.md) hook, before the brokers connect.
`start` also installs a `tracing` subscriber that bridges spans into the tracer, so the spans of [Propagation](./otel-propagation.md) are exported with no further wiring.
With the `logging` feature, the bridge joins the [console logger](./logging.md) the generated `main` installs, in either order, and the log filter applies to the spans it exports.
A service with a subscriber of its own turns the bridge off with [`tracing_bridge(false)`](api:ruststream::otel::export::OtelBuilder::tracing_bridge) and adds it to its own stack.
[`consume_layer`](api:ruststream::otel::export::Otel::consume_layer) and [`publish_layer`](api:ruststream::otel::export::Otel::publish_layer) record the dispatch metrics once `start` has run, named by the messaging semantic conventions and labelled per subscription or destination:

| Instrument | What it measures |
|---|---|
| `messaging.client.consumed.messages` | deliveries received |
| `messaging.process.duration` | handler time |
| `ruststream.messages.processed` | settlements, by `outcome`: `ack`, `nack_requeue`, `nack_drop`, `retry_after` |
| `ruststream.messages.in_flight` | deliveries inside handlers |
| `ruststream.message.queue_time` | time from publish to handler, from the publish-time header the publish layer stamps, recorded for messages that have headers |
| `ruststream.messages.decode_failures`, `ruststream.messages.panics` | payloads the codec rejected, handlers that panicked |
| `messaging.client.sent.messages`, `messaging.client.operation.duration` | publishes and their time |
| `ruststream.message.payload.size` | published payload sizes |
| `ruststream.batch.size` | decoded batch sizes, recorded by batch dispatch once `start` has run |

The publish layer records over publishers with headers and without, and stamps the publish time where the message has headers.
The publish layer on the app does not see the `Out` slots of a router mounted with `include_router`; a router's [`publish_layer`](api:ruststream::runtime::Router::publish_layer) records them.
On both, that router's replies, retry copies and dead letters are recorded twice.
To record each publish once, put the layer on the app where no router has an `Out` slot, and otherwise [on the routers alone](../subscribers/middleware/publish-layer.md#a-layer-of-one-router).

The duration histograms use the buckets the conventions advise, 5 ms to 10 s; [`view`](api:ruststream::otel::export::OtelBuilder::view) changes them per instrument.
With the `poll-diagnostics` feature, [`observe_poll_diagnostics`](api:ruststream::otel::export::Otel::observe_poll_diagnostics) adds the poll-time gauges and counter of [Diagnostics](../subscribers/dispatch/poll-diagnostics.md): `ruststream.handler.poll.average`, `ruststream.handler.poll.p99` and `ruststream.handler.poll.samples`.
[`observe_health`](api:ruststream::otel::export::RunningOtel::observe_health) adds the `ruststream.app.state` gauge over the [health](../application/running/health.md) probe of a running app.
The service's own instruments come from `opentelemetry::global::meter` and go out through the same pipeline.
The example builds them in the same `on_startup` hook, right after `start`, and shares them as [state](../application/state/index.md); an instrument built before `start` records nothing.
Spans and metric points are batched in the background.
The `after_shutdown` hook reads the `RunningOtel` from the state and calls its [`shutdown`](api:ruststream::otel::export::RunningOtel::shutdown), which flushes them once the brokers have stopped.
Dropping a `RunningOtel` without `shutdown` does not wait for a flush, so the points still buffered when the process exits are lost.
[`init`](api:ruststream::otel::export::OtelBuilder::init) builds and starts at once, for a hand-written `#[tokio::main]` that is already inside the runtime; the `RunningOtel` it returns hands out the layers.
[`attach`](api:ruststream::otel::export::OtelBuilder::attach) takes providers built by the caller, and `start` then installs no globals: an exporter of your own, or an in-memory one in a test.
A Grafana dashboard over these instruments is in [`ruststream-grafana`](https://github.com/powersemmi/ruststream-grafana).

## Example

The example exports to a collector on `localhost:4317`; without one, the exporter retries in the background and the service keeps working:

```text
cargo run --example otel_export --features testing,macros,memory,json,otel -- run
```

The app configures the export and hands it to the service.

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

The handler records the instrument it reads from the state.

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
