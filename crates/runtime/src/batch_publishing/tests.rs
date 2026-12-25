use alloc::format;

use super::super::publish::TypedPublisher;
use super::*;
use crate::codec::JsonCodec;
use crate::input::Decoded;
use crate::{Name, SubscriptionSource};
use ruststream::memory::{ConnectedMemoryBroker, MemoryBroker};

struct Confirm {
    reply_to: &'static str,
}

impl BatchPublishingDef for Confirm {
    type Input = Decoded<u32>;
    type Injections = ();
    type Context = ();
    type Reply = u32;
    type Source = Name;

    fn source(&self) -> Self::Source {
        Name::new("orders")
    }

    fn reply_name(&self) -> &str {
        self.reply_to
    }
}

/// A definition filling in nothing but the required items registers without documentation: the
/// trait defaults contribute no description, no schema and no declared outgoing message.
#[test]
fn batch_publishing_def_defaults_register_without_documentation() {
    let def = Confirm {
        reply_to: "confirmations",
    };
    let source = def.source();
    let name = SubscriptionSource::<ConnectedMemoryBroker>::name(&source);
    let meta = batch_publishing_metadata(name, &def);

    assert_eq!(meta.name, "orders");
    assert_eq!(meta.input_type, "u32");
    assert_eq!(meta.output_type, Some("u32"));
    assert!(meta.description.is_none());
    assert!(meta.payload_schema.is_none());
    assert!(meta.headers_schema.is_none());
    assert!(meta.message_name.is_none());
    assert!(meta.message_description.is_none());
    assert!(meta.outgoing.is_empty());
    assert_eq!(def.workers(), Workers::sequential());
    assert_eq!(def.failure_policies(), FailurePolicies::default());
}

/// The mounted handler keeps its wiring out of Debug: it holds a live connection, and a
/// registration dump must not print one.
#[test]
fn handler_debug_hides_the_wiring() {
    let handler = BatchPublishingHandler {
        def: Confirm {
            reply_to: "confirmations",
        },
        codec: JsonCodec,
        publisher: TypedPublisher::with_codec(MemoryBroker::new().publisher(), JsonCodec),
        pipeline: PublishIdentity,
        injections: (),
        decode: FailurePolicy::Drop,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
        size: PhantomData::<fn()>,
    };
    assert_eq!(format!("{handler:?}"), "BatchPublishingHandler { .. }");
}
