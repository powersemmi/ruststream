//! Compile-fail snapshots for the codec surface in a build with no codec feature.
//!
//! "Nothing named a codec" is only an error where the build has no default to fall back to, so
//! these cases cannot live in `tests/ui.rs` (which runs with the tokio set, where the default
//! codec always resolves). They are compiled only in the codec-free build:
//!
//! ```text
//! TRYBUILD=overwrite RUN_UI_TESTS=1 cargo test --no-default-features \
//!     --features testing,memory,macros --test suite ui_codec_free::
//! ```
#![cfg(all(feature = "memory", feature = "macros", not(ruststream_default_codec)))]

#[path = "support/ui_snapshots.rs"]
mod ui_snapshots;

use ui_snapshots::skip_snapshots;

#[test]
fn ui_codec_free() {
    if skip_snapshots() {
        eprintln!("skipping trybuild UI tests; set RUN_UI_TESTS=1 (stable toolchain) to run them");
        return;
    }
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui_codec_free/*.rs");
}
