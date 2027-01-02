---
name: ruststream-testing
description: "Use when writing, fixing or reviewing tests of a service built on RustStream: asserting what a handler received, how it settled and what it published, retries and delays without waiting, swapping state for a test double, testing without a running broker or against one. Use it instead of mocking broker traits or sleeping."
---

# Testing a RustStream service

`TestApp` (the `testing` feature) runs the service's production app, the same builder `main`
runs, with every broker connected in process: no server, no network, no second app for tests.
A publish from the test returns once everything it set off has settled, so the next line can
assert on the result. This guidance targets ruststream 0.8.

```toml
[dev-dependencies]
ruststream = { version = "0.8", features = ["testing"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "test-util"] }
# a networked broker crate brings its in-process mode under its own `testing` feature:
# ruststream-nats = { version = "0.8", features = ["testing"] }
```

## A whole test module

The tests sit beside `fn app()` (`#[cfg(test)] mod tests` in the same file, or `tests/` when the
crate has a library target that exports `app`).

```rust
use ruststream::memory::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Event {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders.confirmed")]
struct Confirmed {
    id: u64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Audit {
    id: u64,
}

#[derive(OutSlot)]
#[publishes(Audit)]
struct Trail;

#[subscriber("orders.incoming", reply)]
async fn confirm(
    event: &Event,
    Out(trail): Out<impl Publisher, Trail>,
) -> Result<Confirmed, HandlerOutcome> {
    if event.id == 0 {
        return Err(HandlerOutcome::drop());
    }
    if trail.message(&Audit { id: event.id }).to("audit").publish().await.is_err() {
        return Err(HandlerOutcome::retry());
    }
    Ok(Confirmed { id: event.id })
}

#[ruststream::app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("orders", "0.1.0"))
        .with_broker(MemoryBroker::new(), |b| b.include(confirm).out(Trail, Publish))
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::memory::prelude::*;
    use ruststream::testing::TestApp;

    use super::{Audit, Confirmed, Event, Trail, app};

    #[tokio::test]
    async fn an_event_is_confirmed_and_audited() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker.message(&Event { id: 5 }).to("orders.incoming").publish().await?;

        broker
            .subscriber("orders.incoming")
            .assert_called_once()
            .with(&Event { id: 5 })
            .settled(HandlerOutcome::ack());
        broker
            .published::<Confirmed>("orders.confirmed")
            .assert_called_once()
            .with(&Confirmed { id: 5 });
        // What left through one `Out` slot, addressed by its marker.
        tb.out::<Trail>()
            .assert_called_once()
            .decoded_as::<Audit>()
            .with(&Audit { id: 5 });
        Ok(())
    }

    #[tokio::test]
    async fn event_zero_is_dropped_and_nothing_leaves() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let broker = tb.broker::<MemoryBroker>();
        broker.message(&Event { id: 0 }).to("orders.incoming").publish().await?;

        broker
            .subscriber("orders.incoming")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        broker.published::<Confirmed>("orders.confirmed").assert_not_called();
        tb.out::<Trail>().assert_not_called();
        Ok(())
    }
}
```

## Rules

### Address everything through the harness

Records are read from the broker handle by name: `broker.subscriber("subject")` for what a
handler received and how it settled, `broker.published::<T>("destination")` for what reached a
destination, `tb.out::<Marker>()` for what left through one `Out` slot. A handler function is not
an assertion target, and `tb.out` takes a slot marker, not a message type.

Wrong:

```rust
confirm.assert_called(1);
assert_eq!(tb.out::<Confirmed>().received(), vec![Confirmed { id: 5 }]);
```

Correct:

```rust
broker.subscriber("orders.incoming").assert_called(1);
broker.published::<Confirmed>("orders.confirmed").assert_called_once().with(&Confirmed { id: 5 });
```

### Test the production app, addressed by the production broker type

`TestApp::start(app())` takes the builder `main` runs. A networked broker is addressed by its own
type, `tb.broker::<NatsBroker>()`; its crate's `testing` feature runs it in process. Never build
a second app for tests, mock a broker trait, or name a broker type of the test's own.

### Play an absent service with stand-ins

`TestApp::with(app(), |stand_ins| ..)` starts the production app beside subscribers of the test's
own on its brokers. Use it when the service requests or publishes something another service handles.

```rust
let tb = TestApp::with(app(), |stand_ins| {
    stand_ins
        .broker::<MemoryBroker>()
        .respond("quotes.request", |request: &QuoteRequest| Quote { price: request.id * 10 })
        .receive("orders.priced", |_: &Priced| HandlerOutcome::ack());
})
.await?;
```

`respond` sends its response to the address a request names, `receive` settles as its closure says, and `include`
mounts a whole handler or chain, for a delay, a transform or a publish of its own. The closures are
plain, not `async`. A stand-in is open before the `after_startup` hooks. In process, what the app
published while it started is handled once `tb.settle().await?` returns. `TestApp::with_live` runs the
same stand-ins against running brokers, where such a message may arrive later.
Where two brokers share a type, `stand_ins.broker_named::<B>(label)` picks one by the label
`with_broker_labeled` gave it.

### Never sleep: settle, and advance a paused clock

`publish().await?` already drives the reaction to a standstill. `tb.settle().await?` does the same
for a reaction the test started some other way. A delay (`retry_after`) is tested on a paused
clock: `#[tokio::test(start_paused = true)]`, then `tb.advance(delay).await?`. On a running clock
the in-process `advance` panics.

To act at the moment something happens (count calls while a live stand runs, release the test on
the n-th delivery), register a hook: `.subscriber("name").on_call(async move |calls| ..)` or
`.published::<T>("name").on_publish(async move |published| ..)`. The hook gets the same
assertions, reading the record at that moment, and the publish returns after it finished.

```rust
#[tokio::test(start_paused = true)]
async fn a_failing_charge_lands_on_the_dead_letter() -> Result<(), Box<dyn Error>> {
    // The app function takes the gateway: the test passes its own and starts the same app.
    let tb = TestApp::start(app(Gateway::failing())).await?;
    tb.message(&Payment { id: 7 }).to("payments").publish().await?;
    let broker = tb.broker::<MemoryBroker>();
    broker
        .subscriber("payments")
        .assert_called_once()
        .settled(HandlerOutcome::retry_after(Duration::from_secs(60)));

    tb.advance(Duration::from_secs(60)).await?;
    tb.advance(Duration::from_secs(60)).await?;
    broker.subscriber("payments").assert_called(3);
    broker
        .published::<Payment>("payments.dead")
        .assert_called_once()
        .with(&Payment { id: 7 });
    Ok(())
}
```

### Pass a replaced dependency to the app function, never build a second app

What a test replaces is a parameter of the app function, such as `fn app(gateway: Gateway) -> impl App`.
`main` passes the production one, the test passes its own, and `TestApp::start(app(gateway))` runs
the same app. A fake with a type of its own sits behind a trait that the app function and the handler
are generic over, so the production type holds no test code.

### Every harness call is fallible

`start`, `publish`, `settle` and `advance` return `Result`; the test returns
`Result<(), Box<dyn Error>>` and uses `?`.

### A compio service rides the compio `TestApp`

`ruststream::testing::compio::TestApp` drives a compio app on the test's own compio runtime, as the
one core, with the same `start`, `broker::<B>()`,
`broker_named(label)`, `settle`, `advance` and `out::<M>()`. The test is a
plain `#[test]` that blocks on `compio::runtime::Runtime::new()?.block_on(..)`. `advance` moves the
runner's virtual clock, which a handler reads through `ruststream::runtime::compio::time::sleep`.
Component page: [Testing a compio app](https://powersemmi.github.io/ruststream/latest/components/runtimes/compio/application/testing/).
See the `ruststream` skill, `references/compio.md`.

### A device service rides the embedded `TestApp`

`ruststream::testing::embedded::TestApp` drives an `EmbeddedApp` on the host with embassy-time's
mock clock, and `tb.advance(d)` moves it. It follows the form of the build: without `alloc` it
drives the fixed form (`FixedHeaders`, slice codecs, the board's `static` bus), and a test binary
that installs `assert_no_alloc::AllocDisabler` as its global allocator fails on an allocation of
the framework. A state with a heap type frees it inside the app's poll, so a device test keeps its
state in `static` counters. Component page: [Testing an embedded app](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/application/testing/).
See the `ruststream` skill, `references/embedded.md`.

## Quick reference

| Need | Call |
|---|---|
| Start | `TestApp::start(app()).await?`; `TestApp::start(app(deps)).await?` with the dependencies the test passes |
| Other services | `TestApp::with(app(), \|stand_ins\| ..)`, then `.respond(..)`, `.receive(..)`, `.include(..)` on `stand_ins.broker::<B>()`, or `broker_named::<B>(label)` where two brokers share a type |
| Input | `broker.message(&v).to("name").publish().await?`; `tb.message(&v)` in a single-broker app; a type with a declared name needs no `.to(..)` |
| Headers | `broker.publish_with_headers("name", &v, &meta).await?`; `.with_headers(&meta)` on the input builder only for a type declaring `#[outgoing(headers = Meta)]` |
| Handler calls | `.assert_called_once()`, `.assert_called(n)`, `.assert_not_called()` |
| What it got | `.with(&v)`, `.received::<T>()`, `.batches::<T>()`, `.with_value(&v)` for a value the delivery already held |
| How it settled | `.settled(HandlerOutcome::ack())`, `.outcomes()`, `.panicked()`; `.assert_last_failed_to_decode()` ends the chain (a payload or a `Headers<T>` contract that failed) |
| Published | `broker.published::<T>("name")`, `.with(&v)`, `.with_header(..)`, `.with_options(&opts)`, `.assert_options_default()` |
| A slot | `tb.out::<Marker>()`, then `.decoded_as::<T>()` |
| Time | `#[tokio::test(start_paused = true)]` and `tb.advance(d).await?`; `tb.drain().await` for `and_after` work |
| At the event | `.subscriber("name").on_call(async move \|calls\| ..)`, `.published::<T>("name").on_publish(async move \|published\| ..)`: runs at each call or publish, before the publish returns |
| A real broker | `TestApp::start_live(app())`, or `TestApp::with_live(app(), ..)` with stand-ins: the same body against a running stand |

Every function has its own page under
<https://powersemmi.github.io/ruststream/latest/components/application/testing/>, and the
[testing module](https://docs.rs/ruststream/latest/ruststream/testing/index.html) on docs.rs is
the API reference.
