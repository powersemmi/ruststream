---
sidebar_position: 1
title: Console
description: "The logging feature prints tracing events on the console, colored, at the verbosity RUST_LOG sets."
---

# Console

The `logging` feature prints `tracing` events on the console, colored, at the verbosity `RUST_LOG` sets.

Take it when the service has no `tracing` subscriber of its own to show what `TracingLogger` emits.

## Example

```text
RUST_LOG=ruststream=debug,info cargo run --example logging --features testing,macros,memory,json,logging -- run
```

The `main` that [`#[ruststream::app]`](../../application/app-macro.md) generates installs the logger on `run`, so a service with the attribute needs no setup.

## Output

The logger writes to stderr, so stdout stays clean for the output of a command such as `asyncapi gen`.
Levels are colored when stderr is a terminal.
`RUST_LOG` sets the filter in the usual directive syntax, and without it the filter is `info`.

A handler emits its own events with `tracing::info!` and its siblings, which need no logger selection.
The events of each delivery and its outcome come from [`TracingLayer`](../tracing-layer.md).

## A hand-written `main`

A hand-written `main` calls [`logging::init`](api:ruststream::logging::init) itself.
To change the defaults it builds a [`Logging`](api:ruststream::logging::Logging): the fallback filter, colors, and whether each line names its target.
`try_init` installs it, and returns [`LoggingInitError`](api:ruststream::logging::LoggingInitError) when the filter does not parse or a subscriber is already installed.

## Another subscriber

A subscriber installed first stays in place: the generated `main` leaves a service's own stack alone, a JSON formatter for one.

With the `otel` feature, the logger and the span bridge of [Export](../otel-export/index.md#traces-and-logs) share one subscriber, whichever of them is installed first.
The log filter then applies to the spans the bridge exports too.
