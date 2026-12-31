---
sidebar_position: 9
title: Failures
description: "What a subscriber does when its handler panics or a payload cannot decode, set per subscriber with on_failure."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Failures

What a subscriber does when its handler panics or a payload cannot decode, set per subscriber with [`on_failure`](api:ruststream::runtime::SubscriberSettings::on_failure).

By default a panic stops the service, and a payload that does not decode is dropped.

## Example

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/failure_policy.rs#defaults"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/failure_policy.rs#defaults"
```

</TabItem>
</Tabs>

## The two policies

A panic fails fast by default.
A loud error names the subscription, the service shuts down gracefully, and `run` returns an error, so an orchestrator restarts it.
This needs an unwinding panic profile: with `panic = "abort"` the process is already gone.

The panic policy covers the handler.
A panic in the subscription's dispatch loop, a worker or one of its threads fails the service whatever the policy.

A decode failure drops the delivery by default, so one malformed payload does not stop the consumer.
It is a payload the codec rejects, a [header contract](./typed-headers/index.md) that does not parse, a missing carried value, or a delivery the broker reports unreadable.

A test checks them with [`panicked`](../application/testing/subscriber-assertions/panicked.md) and [`assert_last_failed_to_decode`](../application/testing/subscriber-assertions/assert-last-failed-to-decode.md).

## What each policy does

Each policy is a [`FailurePolicy`](api:ruststream::runtime::FailurePolicy).

| Policy | What happens to the delivery |
|---|---|
| `fail_fast` | the service stops |
| `drop` | dropped, as the `drop` [outcome](./messages/handler-outcome.md) does |
| `retry` | comes back |
| `retry_after(delay)` | comes back after the delay |
| `skip` | acked to move past it: the message is gone and was never handled |

With `retry` or `retry_after`, a payload that never decodes keeps coming back.

The attribute takes `on_failure(panic = .., decode = ..)`, with either key alone.
The manual form takes a [`FailurePolicies`](api:ruststream::runtime::FailurePolicies) value.

## A panic in a batch handler

The panic policy settles the whole batch, with one outcome for every message.

With `retry`, declare a [cap](./retry-cap/index.md) or use [`retry_after`](./messages/retry-after.md) instead.
Otherwise a batch that panics every time comes back at once.
The cap counts the panic for each message, and a message that reaches it goes to the dead letter.

Where the runtime publishes copies for `retry_after`, a process that exits before the delay is over [loses them](./messages/retry-after.md).

`fail_fast` leaves the batch unsettled.
A message that does not decode keeps to the decode policy.

To answer for one message, return a `Vec<HandlerOutcome>` from a [batch handler](./batches.md).
A vector of the wrong length is itself a panic.

## Move past every failure

An audit trail that must not stop takes `skip` for both.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/failure_policy.rs#skip"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/failure_policy.rs#skip"
```

</TabItem>
</Tabs>

## A payload to read later

Where producers roll a schema change out first, `retry_after` keeps a payload this version cannot read yet.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/failure_policy.rs#tuned"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/failure_policy.rs#tuned"
```

</TabItem>
</Tabs>
