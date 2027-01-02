---
description: "TestApp runs a service's production app in process, drives its brokers and asserts on what its handlers received and published."
---

# Testing

[`TestApp`](api:ruststream::testing::TestApp) runs a service's production app in process, drives its brokers and asserts on what its handlers received and published.
[Compio](../../runtimes/compio/application/testing.md) and [embassy](../../runtimes/embassy/application/testing.md) apps run on a `TestApp` of their own.
