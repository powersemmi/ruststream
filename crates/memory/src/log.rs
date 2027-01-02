//! What a broker keeps of what it published: the per-name log, its bound, and the two log modes.
//!
//! The log is the replay store the [`Seekable`](ruststream_core::Seekable) capability reads back. A
//! [`Discarding`] broker keeps none, so publishing costs the fanout and nothing else and memory
//! does not grow with the message count. A [`Retaining`] broker keeps the newest messages of
//! every name within its [`Retention`] bound, and only its subscriptions can be repositioned.

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};

#[cfg(any(feature = "testing", test))]
use ruststream_core::__alloc::bytes::Bytes;
#[cfg(any(feature = "testing", test))]
use ruststream_core::__alloc::bytes_utils::Str;

use super::DeliveryInner;
#[cfg(any(feature = "testing", test))]
use ruststream_core::RawMessage;

/// How much of one name's publish log a retaining broker keeps.
///
/// The bound is per name: a broker publishing under a thousand names holds up to this much for
/// each of them. Under a bound above zero the newest message always stays, so a payload wider than
/// a byte bound is kept alone rather than dropped on arrival; a bound of zero keeps nothing, the
/// newest message included.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Entry {
///     id: u64,
/// }
///
/// /// Rebuilds its view from everything the broker still holds, on every start.
/// #[subscriber("audit", start_at(MemoryPosition::start()))]
/// async fn rebuild(entry: &Entry) -> HandlerOutcome {
///     tracing::info!(entry.id, "replayed");
///     HandlerOutcome::ack()
/// }
///
/// fn app() -> RustStream {
///     // The last 1024 messages of every name stay replayable.
///     let broker = MemoryBroker::retaining(Retention::Messages(1024));
///     RustStream::new(AppInfo::new("audit", "0.1.0")).with_broker(broker, |b| {
///         b.include(rebuild)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
///
/// A bound of zero keeps nothing: live delivery works, a replay finds nothing and waits for the
/// next publish, and a captured position reads as evicted. A test's published-message assertions
/// read this log, so on such a broker they see nothing; the handler and slot assertions do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Retention {
    /// Keep at most this many messages per name.
    Messages(usize),
    /// Keep at most this many payload bytes per name; header bytes do not count.
    Bytes(usize),
    /// Keep within both bounds at once: whichever is reached first evicts the oldest message.
    MessagesAndBytes {
        /// The message-count bound.
        messages: usize,
        /// The payload-byte bound.
        bytes: usize,
    },
}

impl Retention {
    /// Whether a bound is zero, so that nothing stays.
    const fn keeps_nothing(self) -> bool {
        matches!(
            self,
            Self::Messages(0)
                | Self::Bytes(0)
                | Self::MessagesAndBytes { messages: 0, .. }
                | Self::MessagesAndBytes { bytes: 0, .. }
        )
    }

    /// Whether a name holding `messages` messages of `bytes` payload bytes is within the bound.
    fn admits(self, messages: usize, bytes: usize) -> bool {
        match self {
            Self::Messages(limit) => messages <= limit,
            Self::Bytes(limit) => bytes <= limit,
            Self::MessagesAndBytes {
                messages: message_limit,
                bytes: byte_limit,
            } => messages <= message_limit && bytes <= byte_limit,
        }
    }
}

/// The log mode of a broker that keeps no publish log, and the default of
/// [`MemoryBroker`](super::MemoryBroker).
///
/// [`Seekable`](ruststream_core::Seekable) is not implemented for its subscriptions, so replaying one is a
/// compile error rather than a replay that silently finds nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Discarding;

/// The log mode of a [`MemoryBroker::retaining`](super::MemoryBroker::retaining) broker.
///
/// The newest messages of every name are kept within its [`Retention`] bound, and its
/// subscriptions are [`Seekable`](ruststream_core::Seekable).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Retaining;

/// The closed set of log modes: [`Discarding`] and [`Retaining`].
///
/// Sealed, so the vocabulary cannot grow outside the crate. Which mode a broker carries decides
/// at compile time whether its subscriptions can be repositioned.
pub trait LogMode: sealed::Sealed + Send + Sync + 'static {}

impl LogMode for Discarding {}
impl LogMode for Retaining {}

mod sealed {
    /// Seals [`LogMode`](super::LogMode) and carries the branch generic code takes on the mode.
    pub trait Sealed {
        /// Whether a broker in this mode records what it publishes.
        const RETAINS: bool;
    }

    impl Sealed for super::Discarding {
        const RETAINS: bool = false;
    }

    impl Sealed for super::Retaining {
        const RETAINS: bool = true;
    }
}

/// Whether `Log` records what it publishes, as a constant the compiler folds away: the seek and
/// replay work of a subscription lives behind it, and monomorphization drops it outright from a
/// discarding broker.
pub(super) const fn retains<Log: LogMode>() -> bool {
    <Log as sealed::Sealed>::RETAINS
}

/// The broker's publish log: absent in [`Discarding`] mode, a bounded per-name ring otherwise.
///
/// One value rather than a map beside a flag, so "no log" and "an empty log" cannot disagree.
pub(super) enum LogState {
    /// Nothing is recorded; a publish never reaches this value.
    Discarding,
    /// The per-name rings and what bounds them.
    Recording {
        budget: Budget,
        names: HashMap<Arc<str>, NameLog>,
    },
}

/// What bounds a recording log.
///
/// `Unbounded` is not a user's choice: the test harness installs it on a discarding broker so
/// published-message assertions have something to read. A run is short, and the broker's own code
/// cannot observe the log (seeking does not compile without a retaining broker), so the recording
/// cannot make a test pass where production would fail.
pub(super) enum Budget {
    Bounded(Retention),
    #[cfg(feature = "testing")]
    Unbounded,
}

impl LogState {
    /// The log of a broker retaining under `retention`.
    pub(super) fn recording(retention: Retention) -> Self {
        Self::Recording {
            budget: Budget::Bounded(retention),
            names: HashMap::new(),
        }
    }

    /// Starts recording without a bound, for the length of a harness run. Returns whether this
    /// call is what turned recording on; a log that already records keeps the bound it has.
    #[cfg(feature = "testing")]
    pub(super) fn record_for_harness(&mut self) -> bool {
        if matches!(self, Self::Recording { .. }) {
            return false;
        }
        *self = Self::Recording {
            budget: Budget::Unbounded,
            names: HashMap::new(),
        };
        true
    }

    /// Records the delivery `shared` stands for and returns its absolute sequence number under
    /// its name.
    ///
    /// The key is cloned only for a name recorded for the first time; every later append reuses
    /// the `Arc<str>` the fanout already holds.
    pub(super) fn append(&mut self, shared: &Arc<DeliveryInner>) -> usize {
        let Self::Recording { budget, names } = self else {
            return 0;
        };
        let log = names.entry(Arc::clone(&shared.name)).or_default();
        log.push(
            LogEntry {
                shared: Arc::clone(shared),
            },
            budget,
        )
    }

    /// This name's log, if anything was recorded under it.
    pub(super) fn name(&self, name: &str) -> Option<&NameLog> {
        match self {
            Self::Discarding => None,
            Self::Recording { names, .. } => names.get(name),
        }
    }

    /// The names something is recorded under, for the checks that assert nothing outlives what
    /// wrote it.
    #[cfg(test)]
    pub(super) fn recorded_names(&self) -> Vec<&str> {
        match self {
            Self::Discarding => Vec::new(),
            Self::Recording { names, .. } => names.keys().map(|name| &**name).collect(),
        }
    }

    /// Drops everything recorded under `name`.
    pub(super) fn forget(&mut self, name: &str) {
        if let Self::Recording { names, .. } = self {
            names.remove(name);
        }
    }
}

/// One name's ring of retained messages.
#[derive(Default)]
pub(super) struct NameLog {
    entries: VecDeque<LogEntry>,
    /// Absolute sequence number of the oldest retained message, so positions stay absolute as
    /// the ring moves: a captured position keeps naming the same message until it is evicted.
    first_seq: usize,
    /// Retained payload bytes, tracked rather than recomputed per publish.
    bytes: usize,
}

impl NameLog {
    /// The absolute position of the oldest retained message.
    pub(super) fn first_seq(&self) -> usize {
        self.first_seq
    }

    /// The absolute position the next publish under this name will take.
    pub(super) fn next_seq(&self) -> usize {
        self.first_seq + self.entries.len()
    }

    /// The retained messages from `seq` on, oldest first, each with its absolute position.
    /// Positions below the oldest retained one start the replay at what is left.
    pub(super) fn replay_from(&self, seq: usize) -> impl Iterator<Item = (usize, &LogEntry)> {
        let skip = seq.saturating_sub(self.first_seq);
        self.entries
            .iter()
            .enumerate()
            .skip(skip)
            .map(|(offset, entry)| (self.first_seq + offset, entry))
    }

    /// The retained messages as owned values, for the harness assertions.
    #[cfg(any(feature = "testing", test))]
    pub(super) fn messages(&self, name: &str) -> Vec<RawMessage> {
        // The name is materialized once for the whole window; every message shares it.
        let name = Str::from(name);
        self.entries
            .iter()
            .map(|entry| {
                RawMessage::new(name.clone(), Bytes::copy_from_slice(&entry.shared.payload))
                    .with_headers(entry.shared.headers.clone())
            })
            .collect()
    }

    /// Appends `entry`, evicts what the budget no longer admits, and returns the appended
    /// message's absolute position.
    fn push(&mut self, entry: LogEntry, budget: &Budget) -> usize {
        let seq = self.next_seq();
        self.bytes += entry.shared.payload.len();
        self.entries.push_back(entry);
        // `Budget` has one variant without the harness feature, which makes the match
        // irrefutable there; the shape stays as it is because the other variant exists with it.
        #[cfg_attr(not(feature = "testing"), allow(irrefutable_let_patterns))]
        if let Budget::Bounded(retention) = budget {
            // The newest message stays whatever its width: a payload wider than a byte bound is
            // retained alone, rather than evicted by the same publish that produced it. A bound
            // of zero is a request to keep nothing, which holds for the newest too.
            let floor = usize::from(!retention.keeps_nothing());
            while self.entries.len() > floor
                && (floor == 0 || !retention.admits(self.entries.len(), self.bytes))
            {
                if let Some(evicted) = self.entries.pop_front() {
                    self.bytes -= evicted.shared.payload.len();
                    self.first_seq += 1;
                }
            }
        }
        seq
    }
}

/// One retained message: the very block the fanout handed to the subscribers, so recording a
/// publish is one reference count and replaying it is one more.
pub(super) struct LogEntry {
    shared: Arc<DeliveryInner>,
}

impl LogEntry {
    /// The shared block, for the replay that turns this entry back into a delivery.
    pub(super) fn shared(&self) -> Arc<DeliveryInner> {
        Arc::clone(&self.shared)
    }
}
