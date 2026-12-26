//! What a `#[subscriber]` body returned, on its way into the settlement.
//!
//! An outcome returned in `Err` is the settlement the handler asked for. The `IntoOutcome` and
//! `IntoBatchResult` impls for any `Result<_, E>` cannot tell it from an ordinary error, and a
//! second impl for the outcome as the error would overlap them. Machinery of the macro expansion.

use core::any::Any;

#[cfg(not(ruststream_alloc))]
use super::batch::{BATCH_CAPACITY, Outcomes};
use super::batch::{BatchResult, BatchVec, IntoBatchResult};
use super::handler::{HandlerOutcome, IntoOutcome};

/// The value a handler body returned.
///
/// The conversions are inherent methods, which win over the [`Unchanged`] method of the same
/// name: a return type with an outcome in `Err` takes them, any other type passes through.
#[doc(hidden)]
#[derive(Debug)]
pub struct Returned<T>(pub T);

impl Returned<Result<(), HandlerOutcome>> {
    /// `Ok` acks, `Err` is the outcome.
    #[inline]
    pub fn settling(self) -> HandlerOutcome {
        match self.0 {
            Ok(()) => HandlerOutcome::ack(),
            Err(outcome) => outcome,
        }
    }

    /// The same for the whole batch.
    #[inline]
    pub fn settling_batch(self) -> HandlerOutcome {
        self.settling()
    }
}

impl Returned<Result<HandlerOutcome, HandlerOutcome>> {
    /// Either arm is the outcome.
    #[inline]
    pub fn settling(self) -> HandlerOutcome {
        match self.0 {
            Ok(outcome) | Err(outcome) => outcome,
        }
    }

    /// The same for the whole batch.
    #[inline]
    pub fn settling_batch(self) -> HandlerOutcome {
        self.settling()
    }
}

impl Returned<Result<(), BatchVec<HandlerOutcome>>> {
    /// `Ok` acks the batch, `Err` settles element by element.
    #[inline]
    #[must_use]
    pub fn settling_batch(self) -> BatchResult {
        match self.0 {
            Ok(()) => BatchResult::Uniform(HandlerOutcome::ack()),
            Err(outcomes) => BatchResult::PerElement(outcomes),
        }
    }
}

impl Returned<Result<HandlerOutcome, BatchVec<HandlerOutcome>>> {
    /// `Ok` settles the whole batch, `Err` settles element by element.
    #[inline]
    #[must_use]
    pub fn settling_batch(self) -> BatchResult {
        match self.0 {
            Ok(outcome) => BatchResult::Uniform(outcome),
            Err(outcomes) => BatchResult::PerElement(outcomes),
        }
    }
}

#[cfg(not(ruststream_alloc))]
impl<const N: usize> Returned<Result<(), Outcomes<HandlerOutcome, N>>> {
    /// `Ok` acks the batch, `Err` settles element by element.
    #[inline]
    #[must_use]
    pub fn settling_batch(self) -> BatchResult {
        match self.0 {
            Ok(()) => BatchResult::Uniform(HandlerOutcome::ack()),
            Err(outcomes) => outcomes.into_batch_result(),
        }
    }
}

#[cfg(not(ruststream_alloc))]
impl<const N: usize> Returned<Result<HandlerOutcome, Outcomes<HandlerOutcome, N>>> {
    /// `Ok` settles the whole batch, `Err` settles element by element.
    #[inline]
    #[must_use]
    pub fn settling_batch(self) -> BatchResult {
        match self.0 {
            Ok(outcome) => BatchResult::Uniform(outcome),
            Err(outcomes) => outcomes.into_batch_result(),
        }
    }
}

/// The fallback of [`Returned`]: any other return type is given back unchanged, so it converts
/// (or fails to compile) as it does without the wrapper.
#[doc(hidden)]
pub trait Unchanged {
    /// The type the body returned.
    type Value;

    /// The value as it was.
    fn settling(self) -> Self::Value;

    /// The value as it was.
    fn settling_batch(self) -> Self::Value;
}

impl<T> Unchanged for Returned<T> {
    type Value = T;

    #[inline]
    fn settling(self) -> T {
        self.0
    }

    #[inline]
    fn settling_batch(self) -> T {
        self.0
    }
}

/// Takes the value out as `U` when `T` is `U`.
// Why `Any`: for a return type that names a parameter of the handler, a method on `Returned` is
// chosen before the type is known and would always be the fallback. The comparison folds once the
// function is monomorphised.
#[inline]
fn take<T: 'static, U: 'static>(value: &mut Option<T>) -> Option<U> {
    let value: &mut dyn Any = value;
    value.downcast_mut::<Option<U>>().and_then(Option::take)
}

/// [`Returned::settling`] for a return type that names a parameter of the handler.
#[doc(hidden)]
#[inline]
pub fn generic_outcome<T: IntoOutcome + 'static>(value: T) -> HandlerOutcome {
    let mut value = Some(value);
    if let Some(found) = take::<T, Result<(), HandlerOutcome>>(&mut value) {
        return Returned(found).settling();
    }
    if let Some(found) = take::<T, Result<HandlerOutcome, HandlerOutcome>>(&mut value) {
        return Returned(found).settling();
    }
    // Still there: `take` empties the option only on the branches that return above.
    value.map_or_else(HandlerOutcome::drop, IntoOutcome::into_outcome)
}

// The sizes `generic_batch_result` tries end where the storage does.
#[cfg(not(ruststream_alloc))]
const _: () = assert!(
    BATCH_CAPACITY == 16,
    "the sizes tried end at BATCH_CAPACITY"
);

/// [`Returned::settling_batch`] for a return type that names a parameter of the handler.
#[doc(hidden)]
#[inline]
pub fn generic_batch_result<T: IntoBatchResult + 'static>(value: T) -> BatchResult {
    let mut value = Some(value);
    if let Some(found) = take::<T, Result<(), HandlerOutcome>>(&mut value) {
        return Returned(found).settling_batch().into_batch_result();
    }
    if let Some(found) = take::<T, Result<HandlerOutcome, HandlerOutcome>>(&mut value) {
        return Returned(found).settling_batch().into_batch_result();
    }
    if let Some(found) = take::<T, Result<(), BatchVec<HandlerOutcome>>>(&mut value) {
        return Returned(found).settling_batch();
    }
    if let Some(found) = take::<T, Result<HandlerOutcome, BatchVec<HandlerOutcome>>>(&mut value) {
        return Returned(found).settling_batch();
    }
    // Without `alloc` the capacity is part of the type, so every size a batch may have is tried.
    #[cfg(not(ruststream_alloc))]
    {
        macro_rules! sized {
            ($($size:literal)*) => {$(
                if let Some(found) =
                    take::<T, Result<(), Outcomes<HandlerOutcome, $size>>>(&mut value)
                {
                    return Returned(found).settling_batch();
                }
                if let Some(found) =
                    take::<T, Result<HandlerOutcome, Outcomes<HandlerOutcome, $size>>>(&mut value)
                {
                    return Returned(found).settling_batch();
                }
            )*};
        }
        sized!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16);
    }
    value.map_or_else(
        || BatchResult::Uniform(HandlerOutcome::drop()),
        IntoBatchResult::into_batch_result,
    )
}
