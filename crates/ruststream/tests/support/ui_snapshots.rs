//! The opt-in every compile-fail snapshot runner of the workspace checks, included by `#[path]`.

use std::env;

/// Whether this run skips the snapshots, and whether skipping them is allowed.
///
/// `RUN_UI_TESTS=1` opts in. `REQUIRE_UI_TESTS=1` says a skip is not acceptable in this run: CI
/// sets it wherever it sets the opt-in, so dropping or misspelling the opt-in turns the job red
/// instead of leaving a green run that checked nothing. Both unset is the local default, where
/// the snapshots stay opt-in because they record one toolchain's exact wording.
///
/// # Panics
///
/// Panics when a run that requires the snapshots is not set up to run them.
pub(crate) fn skip_snapshots() -> bool {
    let opted_in = env::var("RUN_UI_TESTS").as_deref() == Ok("1");
    let required = env::var("REQUIRE_UI_TESTS").as_deref() == Ok("1");
    assert!(
        opted_in || !required,
        "REQUIRE_UI_TESTS=1 but RUN_UI_TESTS is not 1: this run would have skipped the UI \
         snapshots and reported success"
    );
    !opted_in
}
