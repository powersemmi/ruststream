---
sidebar_position: 1
title: Dispatch metrics
description: "The two layers of Otel record what the service consumes and publishes, per subscription and destination."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Dispatch metrics

The two layers of `Otel` record what the service consumes and publishes, per subscription and destination.

Add [`consume_layer`](api:ruststream::otel::export::Otel::consume_layer) and [`publish_layer`](api:ruststream::otel::export::Otel::publish_layer) to the app; they record once `start` has run.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/otel_export.rs#layers"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/otel_export.rs#layers"
```

</TabItem>
</Tabs>

The instruments are named by the messaging semantic conventions:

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

The duration histograms use the buckets the conventions advise, 5 ms to 10 s; [`view`](api:ruststream::otel::export::OtelBuilder::view) changes them per instrument.

## Batches

The consume layer does not wrap batch handlers.
A batch subscription records `ruststream.batch.size` and none of the per-delivery instruments, decode failures and panics included.

## Routers

The publish layer on the app does not see the `Out` slots of a router mounted with `include_router`; a router's [`publish_layer`](api:ruststream::runtime::Router::publish_layer) records them.
On both, that router's replies, retry copies and dead letters are recorded twice.
To record each publish once, put the layer on the app where no router has an `Out` slot, and otherwise [on the routers alone](../../subscribers/middleware/publish-layer.md#a-layer-of-one-router).

## Poll time and health

With the `poll-diagnostics` feature, [`observe_poll_diagnostics`](api:ruststream::otel::export::Otel::observe_poll_diagnostics) adds the poll-time gauges and counter of [Diagnostics](../../subscribers/dispatch/poll-diagnostics.md): `ruststream.handler.poll.average`, `ruststream.handler.poll.p99` and `ruststream.handler.poll.samples`.

[`observe_health`](api:ruststream::otel::export::RunningOtel::observe_health) adds the `ruststream.app.state` gauge over the [health](../../application/running/health.md) probe of a running app.
