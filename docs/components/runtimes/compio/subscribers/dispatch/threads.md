---
sidebar_position: 1
title: Threads on compio
sidebar_label: Threads
description: "Core 0 receives every subscription and runs the sequential ones, while workers(n) and threads(n) put handling on other cores."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Threads

Core 0 receives every subscription and runs the sequential ones, while `workers(n)` and `threads(n)` put handling on other cores.

Take `workers(n)` to share cores with the rest of the service, and `threads(n)` to give a subscription cores of its own.
`cores = n` sizes the service.

[Threads](../../../../subscribers/dispatch/threads.md) describes the setting on tokio.

## Example

The service confirms every order with four workers and audits it on core 0.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="crates/ruststream/examples/compio_runtime.rs#placement"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="crates/ruststream/examples/manual/compio_runtime.rs#placement"
```

</TabItem>
</Tabs>

The app places its mounts once at startup, before any thread starts.

| The subscription has | It is handled |
|---|---|
| neither setting | on core 0 |
| `workers(n)` | by `n` workers spread over the shared cores, core 0 included |
| `threads(n)` | on `n` cores of its own, taken in mount order from core 1 up |

The shared cores are those no `threads` mount holds.
Each `workers` mount continues from where the previous one stopped, so mounts do not pile on the first core.
`by_key` keeps the deliveries of one key on one worker.

`threads` mounts that ask for more cores than the app has besides core 0 are an error of the run, and it names each of them.

Core 0 runs on the calling thread and owns the brokers and their connections.
Every further core runs on a thread of its own, pinned to a CPU the process may use.

## The core a handler runs on

A handler reads its core with the `Ctx<Core>` extractor, or with `Core::current()` in the manual form.
[`Core`](api:ruststream::runtime::compio::Core) tells a handler where it runs: `index()`, `count()` and `is_main()`.
Lifecycle hooks run once, on core 0.
