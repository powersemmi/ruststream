//! How the harness finds the in-process transition of a broker type.

use std::any::TypeId;

use ruststream_runtime::testing::TestableRegistration;

/// The registration of the broker type `broker`, or `None` when no crate registered one with
/// [`register_testable_broker!`](crate::register_testable_broker).
pub(super) fn registration_of(broker: TypeId) -> Option<&'static TestableRegistration> {
    TestableRegistration::lookup(broker)
}
