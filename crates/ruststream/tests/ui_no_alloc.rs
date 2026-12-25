//! Compile-fail snapshots of a build without `alloc`: what a device service writes wrong where the
//! fixed rooms are the only rooms there are.
//!
//! ```text
//! TRYBUILD=overwrite RUN_UI_TESTS=1 cargo test --no-default-features \
//!     --features embassy,memory,macros,testing,postcard --test ui_no_alloc
//! ```
#![cfg(not(ruststream_alloc))]

#[path = "support/ui_snapshots.rs"]
mod ui_snapshots;

use ui_snapshots::skip_snapshots;

#[test]
fn ui_no_alloc() {
    if skip_snapshots() {
        eprintln!("skipping trybuild UI tests; set RUN_UI_TESTS=1 (stable toolchain) to run them");
        return;
    }
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui_no_alloc/*.rs");
}
