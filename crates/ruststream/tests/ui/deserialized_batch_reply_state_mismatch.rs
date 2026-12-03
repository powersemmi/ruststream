//! A batch of `Deserialized` frames that answers every frame, whose body reads an app state the
//! app does not have: the error shows the signature the mount expects beside the one the body
//! has.
use ruststream::memory::MemoryBroker;
use ruststream::nonzero;
use ruststream::prelude::*;
use serde::Serialize;

#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

#[derive(Serialize, Outgoing)]
#[outgoing(name = "lengths")]
struct Length {
    bytes: usize,
}

/// The state the body reads, which the app below never sets.
#[derive(Clone)]
struct Counter(usize);

#[subscriber("frames", reply)]
async fn handle(frames: &[Frame<'_>], ctx: &mut Context<'_, (), Counter>) -> Vec<Length> {
    let base = ctx.state().0;
    frames
        .iter()
        .map(|frame| Length {
            bytes: base + frame.0.len(),
        })
        .collect()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(handle.batch(nonzero!(8)))
    });
}
