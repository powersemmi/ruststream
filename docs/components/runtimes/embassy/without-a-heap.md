---
sidebar_position: 2
title: Without a heap
description: "A device service built without alloc keeps its data in storage of a fixed size, and its calls that can run out of room return a Result."
---

# Without a heap

Without `alloc` a device service keeps its data in storage of a fixed size, and a call that can run out of room returns a `Result`.

[Typed headers](../../subscribers/typed-headers/index.md) and [work after the ack](../../subscribers/messages/and-after.md) describe these calls on tokio.

## Example

A handler that publishes with a header and registers work for after the ack:

```rust reference="crates/ruststream/tests/doc_device.rs#fixed-forms"
```

## The differences

A build without `alloc` allocates nothing at startup or per message.

| What the code does | Without `alloc` |
|---|---|
| Sets headers | a `FixedHeaders` map, whose `insert` returns a `Result`; a publish takes it by value: `.with_headers(headers)`; an `OutgoingMessage` borrows it |
| Names a codec | a [slice codec](../../subscribers/codecs/slice-codecs.md) |
| Registers `ctx.after(..)`, `ctx.after_ack(..)` or `ctx.after_settle(..)` | the call returns a `Result` |
| Reads failures in `.error` | borrowed: `async move \|failures: &Failures\| ..` |
| Reads the state in a hook or a handler | borrowed: `async \|state: &State\| ..` |
| Takes a batch | the mount names its size |
| Opens the local bus | the board declares a [`static` `LocalMemoryBus`](./memory/local.md), and the broker is built over it |
| Selects a logger | `LogLogger` or `DefmtLogger`, whichever the build enables |

The continuation of [`and_after`](../../subscribers/messages/and-after.md) lives in a room of 128 bytes.

Cargo features add up.
One crate of the dependency graph that turns `alloc` on turns it on for the whole build.
