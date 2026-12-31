---
sidebar_position: 1
title: Source of the count
description: "A cap above one attempt reads its count from the broker, or from a header on the retry copy."
---

# Source of the count

A cap above one attempt reads its count from the broker, or from a header on the retry copy.

Read this before a cap goes on a broker that may not count, or when the startup refuses one.

The broker counts the deliveries itself where the subscription declares that.
Otherwise the count travels in the header [`RETRY_COUNT_HEADER`](api:ruststream::runtime::RETRY_COUNT_HEADER) (`x-ruststream-retry-count`) of the copy a retry publishes.
The publisher has to write headers and the subscription has to read them.
A broker that moves a spent delivery itself needs neither.

The in-memory broker reports a count with each delivery, and the cap reads it.
Its subscriptions do not declare that, so a cap above one there still needs a publisher that writes headers, as the default one does.

## Example

A service whose cap nothing counts refuses to start, and the error names the subscription and the ways out.
This is the error for `max_attempts(3)` on `payments`, with copies going to `payments`:

```text
subscription `payments`: `max_attempts(3)` cannot be applied: nothing counts the attempts.
The broker's count: this subscription does not declare that the broker counts its
deliveries. The retry header: a retry copy to `payments` is sent without headers. Name a
publisher that writes headers with `.out_retry(policy)` after the declaration, remove the
`.out_retry(..)` that names one without them, or subscribe in a mode in which the broker
counts the deliveries itself, if the subscription has one. Or declare `max_attempts(1)`,
which ends a message at its first failure and needs no count, or remove `.max_attempts(..)`
```

A subscription mode with its own reason for keeping no count prints that reason and its own way out instead.

## What to do

- Name a publisher that writes headers with [`.out_retry(policy)`](../retry-destination.md), or remove the `.out_retry(..)` that names one without them.
- Subscribe in a mode in which the broker counts, if there is one.
- Where the subscription reads the payload alone, no publisher helps: read a format with headers, if the broker offers one.
- Declare `max_attempts(1)`, which [allows one attempt](./index.md#one-attempt), or remove the cap.

Where the types at the mount site already say that nothing counts, `max_attempts(..)` does not compile at any number, 1 included.
A single attempt there is a dead letter alone, or [`HandlerOutcome::drop()`](../messages/handler-outcome.md) on a failure.

Where a transform names the destination of each copy, a subscription that reads headers starts with a warning only.
The transform has to [choose names that take headers](../retry-destination.md): a copy sent elsewhere loses its count, and the message can keep coming back past the cap.
