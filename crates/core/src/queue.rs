//! Which publish layers a queue can run, by what its envelope holds.

use core::marker::PhantomData;

/// The terminal publish pipeline: no middleware, just the broker send. The default where
/// neither the app ([`publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.publish_layer))
/// nor the router ([`Router::publish_layer`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.Router.html#method.publish_layer))
/// adds a layer.
// Why here: the bound on `EnvelopeKind::Queue` names it, and that bound is what lets a service
// generic over its broker, with no publish layers, compile without naming the envelope.
#[derive(Debug, Clone, Copy, Default)]
pub struct PublishIdentity;

/// The queue fits under the publish layers of `Layers`. Machinery.
// A queue without headers that a layer is over fails deeper, with the error that names both. What
// is reported here is a queue nobody named: a service generic over its broker.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "a publish layer runs over a publisher, and nothing here says whether that \
               publisher writes headers",
    label = "the bounds here do not say that this publisher writes headers",
    note = "add it to the `where` clause, on the publisher: \
            `Publisher<Payload: PayloadForm<Envelope = Headered>>` (`PayloadForm` and `Headered` \
            are in `ruststream`)"
)]
pub trait FitsLayers<Layers> {}

/// A queue whose envelope has headers, named in errors by its publisher and its position. Machinery.
#[doc(hidden)]
#[derive(Debug)]
pub struct HeaderedQueue<Publisher, Position>(PhantomData<fn() -> (Publisher, Position)>);

/// A queue whose envelope is the payload alone, named in errors by its publisher and its position. Machinery.
#[doc(hidden)]
#[derive(Debug)]
pub struct PayloadQueue<Publisher, Position>(PhantomData<fn() -> (Publisher, Position)>);

impl<Publisher, Position, Layers> FitsLayers<Layers> for HeaderedQueue<Publisher, Position> {}

impl<Publisher, Position> FitsLayers<PublishIdentity> for PayloadQueue<Publisher, Position> {}
