//! The warnings of the publish layers left out, at startup and at a publish, and what they
//! remember, so a publish tells of each destination once.

use core::fmt;
use core::sync::atomic::{AtomicU32, Ordering};

#[cfg(ruststream_alloc)]
use alloc::sync::Arc;

use ruststream_core::diag::warn;

use super::bare::short_name;

/// How many destinations one layer is told of; the ones after them are left out silently.
const ROOM: usize = 4;

/// The places of one memory: the destinations already told of, as hashes.
type Heard = [AtomicU32; ROOM];

/// What one layer of one mount was told of. Loads and stores only: thumbv6m has no
/// compare-exchange, and the worst a race costs is a line written twice.
///
/// With a heap the clones of a `Told` share one memory, so the clones of a slot warn once
/// between them; a mount takes a memory of its own with [`separate`](Self::separate). Without a
/// heap a clone copies the memory, and each clone warns by itself.
#[doc(hidden)]
#[derive(Debug)]
#[cfg_attr(ruststream_alloc, derive(Clone))]
pub struct Told(
    #[cfg(ruststream_alloc)] Arc<Heard>,
    #[cfg(not(ruststream_alloc))] Heard,
);

impl Told {
    #[cfg(ruststream_alloc)]
    pub(super) fn new() -> Self {
        Self(Arc::new([const { AtomicU32::new(0) }; ROOM]))
    }

    #[cfg(not(ruststream_alloc))]
    pub(super) const fn new() -> Self {
        Self([const { AtomicU32::new(0) }; ROOM])
    }

    /// Leaves the memory shared with the clones for one of this value's own. Without a heap a
    /// memory is never shared.
    #[cfg(ruststream_alloc)]
    pub(super) fn separate(&mut self) {
        *self = Self::new();
    }

    /// A clone already has a memory of its own.
    #[cfg(not(ruststream_alloc))]
    #[allow(clippy::unused_self, clippy::needless_pass_by_ref_mut)] // one signature for both builds
    pub(super) const fn separate(&mut self) {}

    /// Whether nothing was told yet. One load, and the answer for a publisher whose type has no
    /// headers, which leaves a layer out of every destination alike.
    pub(super) fn is_empty(&self) -> bool {
        self.0[0].load(Ordering::Relaxed) == 0
    }

    /// Makes [`is_empty`](Self::is_empty) false where there was nothing to tell.
    #[cfg(ruststream_alloc)]
    pub(super) fn mark(&self) {
        if self.is_empty() {
            self.0[0].store(1, Ordering::Relaxed);
        }
    }

    /// Whether `key` is new, remembering it where there is room.
    fn first(&self, key: u32) -> bool {
        #[allow(clippy::explicit_iter_loop)] // `self.0` is an array or an `Arc` of one
        for slot in self.0.iter() {
            match slot.load(Ordering::Relaxed) {
                0 => {
                    slot.store(key, Ordering::Relaxed);
                    return true;
                }
                told if told == key => return false,
                _ => {}
            }
        }
        false
    }
}

#[cfg(not(ruststream_alloc))]
impl Clone for Told {
    fn clone(&self) -> Self {
        let copy = Self::new();
        for (to, from) in copy.0.iter().zip(&self.0) {
            to.store(from.load(Ordering::Relaxed), Ordering::Relaxed);
        }
        copy
    }
}

impl Default for Told {
    fn default() -> Self {
        Self::new()
    }
}

/// FNV-1a over the destination, mixed with the layer's position in a list; never zero, which
/// marks a free place.
fn key(position: usize, destination: &str) -> u32 {
    let seed = 0x811c_9dc5 ^ u32::try_from(position).unwrap_or(u32::MAX);
    destination.bytes().fold(seed, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    }) | 1
}

/// What a subscription publishes where a layer may be left out.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum Publishes {
    /// Its replies.
    Replies,
    /// Its retry copies.
    RetryCopies,
    /// Its dead letters.
    DeadLetters,
    /// What its body publishes through this slot.
    Slot(&'static str),
}

impl fmt::Display for Publishes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Replies => f.write_str("its replies"),
            Self::RetryCopies => f.write_str("its retry copies"),
            Self::DeadLetters => f.write_str("its dead letters"),
            Self::Slot(slot) => write!(f, "its slot `{slot}`"),
        }
    }
}

/// What a startup warning names besides the layer: the subscription, what it publishes and the
/// destination, where startup knows one.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct LeftOut<'a> {
    subscription: &'a str,
    publishes: Publishes,
    destination: Option<&'a str>,
}

impl<'a> LeftOut<'a> {
    pub(crate) const fn new(
        subscription: &'a str,
        publishes: Publishes,
        destination: Option<&'a str>,
    ) -> Self {
        Self {
            subscription,
            publishes,
            destination,
        }
    }

    pub(super) const fn destination(&self) -> Option<&'a str> {
        self.destination
    }

    /// Warns that `layer`, at `position` of what `told` belongs to, is left out, and marks the
    /// destination so that no publish says it again.
    #[cold]
    pub(super) fn tell(&self, told: &Told, position: usize, layer: &'static str) {
        let Self {
            subscription,
            publishes,
            destination,
        } = *self;
        let layer = short_name(layer);
        // Without a destination too: over a publisher whose type has no headers this is what
        // keeps the publishes silent.
        told.first(key(position, destination.unwrap_or_default()));
        if let Some(destination) = destination {
            warn!(
                target: "ruststream::lifecycle",
                layer = %layer,
                subscription = %subscription,
                publishes = %publishes,
                destination = %destination,
                "the publish layer writes headers and this publisher keeps none here, so its \
                 messages leave without the layer; a layer that writes no header should be a \
                 `BarePublishLayer`",
            );
        } else {
            warn!(
                target: "ruststream::lifecycle",
                layer = %layer,
                subscription = %subscription,
                publishes = %publishes,
                "the publish layer writes headers and this publisher keeps none here, so its \
                 messages leave without the layer; a layer that writes no header should be a \
                 `BarePublishLayer`",
            );
        }
    }
}

/// Says that a publish left `layer` out for `destination`, the first time it does.
#[cold]
pub(super) fn tell_publish(told: &Told, position: usize, layer: &'static str, destination: &str) {
    if told.first(key(position, destination)) {
        warn!(
            target: "ruststream::dispatch",
            layer = %short_name(layer),
            destination = %destination,
            "a publish layer writes headers and this destination keeps none, so it is left out of \
             the publish",
        );
    }
}
