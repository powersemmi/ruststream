//! Compile-fail snapshot of the CLI: an embedded app is not a tokio app, and the error names the
//! fix.
//!
//! ```text
//! TRYBUILD=overwrite RUN_UI_TESTS=1 cargo test -p ruststream-cli --test ui
//! ```

#[path = "../../ruststream/tests/support/ui_snapshots.rs"]
mod ui_snapshots;

use ui_snapshots::skip_snapshots;

#[test]
fn ui() {
    if skip_snapshots() {
        eprintln!("skipping trybuild UI tests; set RUN_UI_TESTS=1 (stable toolchain) to run them");
        return;
    }
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
