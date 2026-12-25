//! Compile-fail snapshots for the `ruststream-macros` diagnostics, and the legal combinations
//! that must keep compiling.
//!
//! Each `tests/ui/*.rs` case feeds the `#[subscriber]` / `#[ruststream::app]` / `derive(MessageInfo)`
//! macros a misuse and pins the compile error against a `.stderr` snapshot, so a regression in a
//! macro's diagnostics (a reworded or dropped message, a shifted span) fails the build. Each
//! `tests/ui/pass/*.rs` case is a combination that looks like a misuse but is legal; it compiles
//! and runs.
//!
//! The snapshots are rustc-version-sensitive, and CI builds a floor..stable matrix, so they are
//! pinned to a single toolchain: the run sets `RUN_UI_TESTS=1` (only the stable `cargo test` job
//! does), and every other run - the floor job, a local `cargo test` without the flag - skips. To
//! refresh the snapshots after an intentional message change, run on stable:
//!
//! ```text
//! TRYBUILD=overwrite RUN_UI_TESTS=1 cargo test --features "$(just --evaluate tokio_set)" --test suite ui::
//! ```

#![cfg(all(feature = "macros", feature = "memory", feature = "json"))]

#[path = "support/ui_snapshots.rs"]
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
    t.pass("tests/ui/pass/*.rs");
}
