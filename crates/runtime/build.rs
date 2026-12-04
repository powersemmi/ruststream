//! Reads the variant of the build from the contract crate: `ruststream_alloc` is on when
//! `ruststream-core` was built with `alloc`, whichever crate asked for it, so every crate of the
//! build holds one representation.
//!
//! `ruststream_default_codec` is on when the build has a default codec: a heap codec (`json`,
//! `cbor`, `msgpack`), or without `alloc` a slice codec (`json-core`, `postcard`). The crates that
//! depend on this one read it as `DEP_RUSTSTREAM_RUNTIME_DEFAULT_CODEC`.

use std::env;

fn feature(name: &str) -> bool {
    env::var_os(format!("CARGO_FEATURE_{name}")).is_some()
}

fn main() {
    println!("cargo::rustc-check-cfg=cfg(ruststream_alloc)");
    println!("cargo::rerun-if-env-changed=DEP_RUSTSTREAM_CORE_ALLOC");
    println!("cargo::rustc-check-cfg=cfg(ruststream_tracing)");
    println!("cargo::rerun-if-env-changed=DEP_RUSTSTREAM_CORE_TRACING");
    println!("cargo::rustc-check-cfg=cfg(ruststream_default_codec)");
    if env::var_os("DEP_RUSTSTREAM_CORE_TRACING").is_some() {
        println!("cargo::rustc-cfg=ruststream_tracing");
    }
    let alloc = env::var_os("DEP_RUSTSTREAM_CORE_ALLOC").is_some();
    if alloc {
        println!("cargo::rustc-cfg=ruststream_alloc");
    }
    let heap_codec = feature("JSON") || feature("CBOR") || feature("MSGPACK");
    let slice_codec = !alloc && (feature("JSON_CORE") || feature("POSTCARD"));
    if heap_codec || slice_codec {
        println!("cargo::rustc-cfg=ruststream_default_codec");
        println!("cargo::metadata=default_codec=1");
    }
}
