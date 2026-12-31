---
description: "The app selects the logger the framework reports through, and nothing is reported until it does."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Logging

The app selects the logger the framework reports through, and nothing is reported until it does.

The app's [`logger`](api:ruststream::runtime::RustStream::logger) step selects it, here `TracingLogger` from `ruststream::diagnostics`.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/logging.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/logging.rs#app"
```

</TabItem>
</Tabs>

The framework reports what fails or is refused while it dispatches, publishes, starts and stops, such as a message that failed to decode, and a report about a message names the subscription and the message type.

## The loggers

Each logger is compiled by a feature:

| Logger | Feature | Reports through |
| --- | --- | --- |
| [`TracingLogger`](api:ruststream::diagnostics::TracingLogger) | `tracing` | `tracing` events, filtered by the subscriber the service installed |
| [`LogLogger`](api:ruststream::diagnostics::LogLogger) | `log` | records for the `log` crate, filtered by `log::max_level()` and the installed logger |
| [`DefmtLogger`](api:ruststream::diagnostics::DefmtLogger) | `defmt` | defmt lines, filtered by defmt's level |

`tracing` needs `alloc`: the tokio runner turns it on, and an embassy app with a heap turns it on itself.
A build without a heap selects `LogLogger` or `DefmtLogger`, as on the [embedded runtime](../../application/embedded-runtime/index.md).

To see the events of `TracingLogger` in a terminal, take the [console logger](./console.md).

## Silencing a report

Every warning stays on, and the level of the backend silences it: `RUST_LOG=ruststream=error`, `log::set_max_level` or defmt's level.
Decode failures and failed publishes are at `WARN`.

## Two apps in one process

The selection is process-wide, like the `log` crate's.
Two apps in one process share one logger, and the app that starts last decides.
