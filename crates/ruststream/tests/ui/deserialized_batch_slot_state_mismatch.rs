//! A batch of `Deserialized` frames with an `Out` slot whose body reads an app state the app does
//! not have: the error shows the signature the mount expects beside the one the body has.
use ruststream::memory::prelude::*;

#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

#[derive(Outgoing, Serialized)]
#[outgoing(name = "audit")]
struct Entry(Vec<u8>);

#[derive(OutSlot)]
#[publishes(Entry)]
struct Audit;

/// The state the body reads, which the app below never sets.
#[derive(Clone)]
struct Counter(u32);

#[subscriber("frames")]
async fn on_frames(
    frames: &[Frame<'_>],
    ctx: &mut Context<'_, (), Counter>,
    Out(audit): Out<impl Publisher, Audit>,
) -> HandlerOutcome {
    let _ = ctx.state().0;
    for frame in frames {
        if audit.message(&Entry(frame.0.to_vec())).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
    }
    HandlerOutcome::ack()
}

fn main() {
    let _ = RustStream::new(AppInfo::new("svc", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
        b.include(on_frames.batch(nonzero!(8))).out(Audit, Publish)
    });
}
