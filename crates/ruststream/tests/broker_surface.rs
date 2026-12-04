//! What a broker crate that ships both variants names through the facade on the heap variant:
//! the guard it writes against a heap framework expands its items, and the sharing it picks
//! beside a multi-thread runtime is `Sync`.

use std::any::type_name;
use std::rc::Rc;
use std::sync::Arc;

use ruststream::diagnostics::warn;
use ruststream::runtime::IfSend;

ruststream::if_heap_variant! {
    /// Compiled only where the framework is the heap variant.
    fn heap_variant() -> bool {
        true
    }
}

#[test]
fn the_guard_of_a_heap_framework_expands_its_items() {
    assert!(heap_variant());
}

#[test]
fn a_multi_thread_build_shares_state_through_a_sync_handle() {
    type Shared = IfSend<Arc<u32>, Rc<u32>>;
    assert_eq!(type_name::<Shared>(), type_name::<Arc<u32>>());
}

#[test]
fn a_broker_reports_through_the_logger_the_app_selected() {
    let code = 7;
    warn!(target: "ruststream::broker", code = code, "a read of the connection failed");
}
