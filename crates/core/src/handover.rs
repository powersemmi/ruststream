//! One value handed from a call to the side that made it.

#[cfg(not(feature = "send"))]
use core::cell::RefCell;
use core::fmt;

// Between the tasks of one thread a `RefCell` is the whole lock; with `send` the future that holds
// the place may move between threads, so the place is `Sync`. Nobody ever waits for it.
#[cfg(not(feature = "send"))]
type Room<Value> = RefCell<Option<Value>>;
#[cfg(feature = "send")]
type Room<Value> = spin::Mutex<Option<Value>>;

/// A place for one value, filled through a shared borrow and emptied by its owner. Machinery: a
/// request that travels a publish pipeline, whose stages return no value, leaves what waits for
/// its response here.
#[doc(hidden)]
pub struct Handover<Value>(Room<Value>);

impl<Value> Handover<Value> {
    /// An empty place.
    #[must_use]
    pub const fn new() -> Self {
        Self(Room::new(None))
    }

    /// Puts `value` in the place.
    pub fn put(&self, value: Value) {
        #[cfg(not(feature = "send"))]
        self.0.replace(Some(value));
        #[cfg(feature = "send")]
        {
            *self.0.lock() = Some(value);
        }
    }

    /// The value, where one was put.
    #[must_use]
    pub fn into_value(self) -> Option<Value> {
        self.0.into_inner()
    }
}

impl<Value> Default for Handover<Value> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Value> fmt::Debug for Handover<Value> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handover").finish_non_exhaustive()
    }
}
