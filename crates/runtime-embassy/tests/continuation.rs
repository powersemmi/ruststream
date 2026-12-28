//! An `and_after` continuation on the embedded runner: it runs once the delivery is settled, and
//! the runner keeps it in the one box the outcome made, not a second one around it.
//!
//! The driver task sends a frame whose continuation reads how many deliveries were acked by the
//! time it runs. It then publishes on the local bus and counts the allocations of a delivery that
//! leaves a continuation against one that leaves none.

// A thread-mode embassy task is never sent anywhere, and the app holds a bus that is not `Send`.
#![allow(clippy::future_not_send)]

mod support;

use core::cell::Cell;
use core::sync::atomic::{AtomicU32, Ordering};
use std::alloc::System;

use embassy_executor::Spawner;
use ruststream::memory::local::{LocalMemoryBroker, LocalMemorySource};
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts};
use ruststream::{Deserialized, subscriber};
use ruststream_runtime_embassy::frames::{Frame, FrameBroker, FrameSource, Frames, Settlements};
use static_cell::StaticCell;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use support::{passed, publish, run, settle};

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// The board's bus: each subscription holds four messages.
type Bus = LocalMemoryBroker<4>;

/// A job as its bytes.
#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// What the continuations added up.
static RAN: AtomicU32 = AtomicU32::new(0);

/// The acked frames as the continuation of a frame found them when it ran.
static ACKED_AT_RUN: AtomicU32 = AtomicU32::new(u32::MAX);

/// Acks every job and leaves nothing behind.
#[subscriber(LocalMemorySource::new("bus/plain"))]
async fn on_plain(job: &Job<'_>) -> HandlerOutcome {
    let _ = job.0;
    HandlerOutcome::ack()
}

/// Acks every job and leaves a continuation behind, one word wide.
#[subscriber(LocalMemorySource::new("bus/after"))]
async fn on_after(job: &Job<'_>) -> HandlerOutcome {
    let weight = u32::from(job.0[0]);
    HandlerOutcome::ack().and_after(async move {
        RAN.fetch_add(weight, Ordering::Relaxed);
    })
}

/// Acks every frame and leaves a continuation that reads how many frames are acked.
#[subscriber(FrameSource::new("frames"))]
async fn on_frame(
    _job: &Job<'_>,
    ctx: &mut Context<'_, (), &'static Settlements>,
) -> HandlerOutcome {
    let settled = *ctx.state();
    HandlerOutcome::ack().and_after(async move {
        ACKED_AT_RUN.store(settled.acked(), Ordering::Relaxed);
    })
}

#[ruststream::app(runtime = embassy)]
fn app(
    bus: Bus,
    frames: &'static Frames,
    settled: &'static Settlements,
) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new()
        .with_state(settled)
        .with_broker(bus, |b| b.include(on_plain).include(on_after))
        .with_broker(FrameBroker::new(frames, settled), |b| b.include(on_frame))
}

/// What the scenario keeps in statics.
struct Stand {
    bus: Bus,
    frames: Frames,
    settled: Settlements,
    done: Cell<bool>,
}

/// Allocations one delivery makes on its way through the app, its publish excluded.
async fn allocations_of(bus: &Bus, topic: &'static str, job: u8) -> usize {
    publish(bus, topic, &[job]).await;
    let delivery = Region::new(ALLOCATOR);
    settle().await;
    delivery.change().allocations
}

async fn check_continuations(spawner: Spawner, stand: &'static Stand) {
    let app = app::task(stand.bus.clone(), &stand.frames, &stand.settled);
    spawner.spawn(app.expect("the app task is free"));
    settle().await;

    let frame = Frame::new(&[1]).expect("one byte fits a frame");
    stand.frames.try_send(frame).expect("the channel has room");
    settle().await;
    let acked_at_run = ACKED_AT_RUN.load(Ordering::Relaxed);

    // The first continuation sizes the host's lists; the ones measured come after it.
    allocations_of(&stand.bus, "bus/after", 1).await;
    allocations_of(&stand.bus, "bus/plain", 1).await;
    let ran_before = RAN.load(Ordering::Relaxed);

    let plain = allocations_of(&stand.bus, "bus/plain", 1).await;
    let after = allocations_of(&stand.bus, "bus/after", 5).await;
    let ran = RAN.load(Ordering::Relaxed) - ran_before;

    app::CONTROL.stop();
    settle().await;

    assert_eq!(ran, 5, "what the measured continuation added up");
    assert_eq!(
        acked_at_run, 1,
        "frames acked when the continuation of the only frame ran"
    );
    passed("a continuation runs once its delivery is settled");
    assert_eq!(
        after - plain,
        1,
        "allocations a continuation adds to a delivery: the outcome's box alone"
    );
    passed("a continuation is boxed once");
}

#[embassy_executor::task]
async fn drive(spawner: Spawner, stand: &'static Stand) {
    check_continuations(spawner, stand).await;
    stand.done.set(true);
}

fn main() {
    static STAND: StaticCell<Stand> = StaticCell::new();

    let stand: &'static Stand = STAND.init(Stand {
        bus: Bus::new(),
        frames: Frames::new(),
        settled: Settlements::new(),
        done: Cell::new(false),
    });
    run(
        |spawner: Spawner| {
            spawner.spawn(drive(spawner, stand).expect("the driver task is free"));
        },
        || stand.done.get(),
    );
}
