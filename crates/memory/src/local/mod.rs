//! The in-process broker for local runtimes: [`LocalMemoryBroker`], on embassy-sync channels.
//!
//! It is a full broker, and the reference implementation of the contract for a broker whose
//! types are not `Send`. Its types are not `Send` on embassy alone; next to a multi-thread
//! runtime (`compio`) the bus shares its state by `Arc` behind a critical section, and its types
//! are `Send`.
//!
//! It runs on any executor and builds without `std`. With the framework's `alloc` the bus lives on
//! the heap and a broker is built with `new()`. Without it the bus is a `LocalMemoryBus` of fixed
//! size that the board declares as a `static`, and a broker is built over it. A device service uses
//! it for queues between the parts of one firmware; the host harness drives it in tests.
//!
//! - [`LocalMemoryBroker`], [`ConnectedLocalMemoryBroker`], [`ClosedLocalMemoryBroker`]: the
//!   lifecycle ladder of the bus. Its first const parameter is the capacity of each subscription.
//! - [`LocalMemorySource`], [`LocalMemorySubscriber`], [`LocalMemoryMessage`]: a subscription to
//!   one name, its stream and batches, and one delivery with its settlement.
//! - [`LocalMemoryPublish`], [`LocalMemoryPublisher`]: the publish policy and the live publisher.
//! - [`LocalMemoryError`]: a publish to a full subscription, or any use of a shut-down bus.
//! - [`prelude`]: the bus and the contract traits a device service calls it through.
//!
//! How a service uses it is taught on the component pages:
//! [on a device](https://powersemmi.github.io/ruststream/latest/components/runtimes/embassy/memory/local/) and
//! [on compio](https://powersemmi.github.io/ruststream/latest/components/runtimes/compio/memory/local/).
//!
//! # Examples
//!
//! ```
//! # #[cfg(ruststream_alloc)]
//! # {
//! use futures::StreamExt;
//! use ruststream::{Outgoing, Serialized};
//! use ruststream_memory::local::prelude::*;
//! use ruststream_runtime::PublishExt;
//!
//! /// A reading, as its bytes.
//! #[derive(Outgoing, Serialized)]
//! #[outgoing(name = "sensors/temp")]
//! struct Reading(Vec<u8>);
//!
//! /// Two tasks of one firmware: the sensor publishes, the logger reads.
//! async fn firmware() -> Result<Vec<u8>, LocalMemoryError> {
//!     let connected = LocalMemoryBroker::<8>::new().connect().await?;
//!     let mut readings = LocalMemorySource::new("sensors/temp")
//!         .subscribe(&connected)
//!         .await?;
//!     let sensor = connected.publisher();
//!     for celsius in [21u8, 22] {
//!         let reading = Reading(vec![celsius]);
//!         sensor.message(&reading).publish().await.expect("the bus is open and has room");
//!     }
//!
//!     let mut logged = Vec::new();
//!     let mut deliveries = core::pin::pin!(readings.stream());
//!     for _ in 0..2 {
//!         let Some(Ok(reading)) = deliveries.next().await else {
//!             unreachable!("the bus is open and its stream yields no error");
//!         };
//!         logged.push(reading.payload()[0]);
//!         reading.ack().await.expect("the bus settles");
//!     }
//!     connected.shutdown().await?;
//!     Ok(logged)
//! }
//!
//! assert_eq!(embassy_futures::block_on(firmware()), Ok(vec![21, 22]));
//! # }
//! ```
//!
//! Without `alloc` the same two tasks share a `static` bus:
//!
//! ```
//! # #[cfg(not(ruststream_alloc))]
//! # {
//! use futures::StreamExt;
//! use ruststream_memory::local::prelude::*;
//! use ruststream_runtime::PublishExt;
//!
//! static BUS: LocalMemoryBus<8> = LocalMemoryBus::new();
//!
//! /// A reading, as its bytes, for `sensors/temp`.
//! struct Reading([u8; 1]);
//! # use ruststream_core::wire::{Serialized, WireBytes};
//! # use ruststream_core::{EncodeBuf, FixedName, MessageHeaders, NoHeaders, OutgoingDestination};
//! # use ruststream_runtime::{MessageWire, SerializedWire};
//! # impl Serialized for Reading {
//! #     type Error = core::convert::Infallible;
//! #     fn wire_bytes(&self, _: &mut EncodeBuf) -> Result<WireBytes<'_>, Self::Error> {
//! #         Ok(WireBytes::Own(&self.0))
//! #     }
//! # }
//! # impl MessageWire for Reading { type Wire = SerializedWire; }
//! # impl MessageHeaders for Reading { type Contract = NoHeaders; }
//! # impl OutgoingDestination for Reading {
//! #     type Form = FixedName;
//! #     const DESTINATION: &'static str = "sensors/temp";
//! # }
//!
//! /// Two tasks of one firmware: the sensor publishes, the logger reads.
//! async fn firmware() -> Result<[u8; 2], LocalMemoryError> {
//!     let connected = LocalMemoryBroker::new(&BUS).connect().await?;
//!     let mut readings = LocalMemorySource::new("sensors/temp")
//!         .subscribe(&connected)
//!         .await?;
//!     let sensor = connected.publisher();
//!     for celsius in [21u8, 22] {
//!         let reading = Reading([celsius]);
//!         sensor.message(&reading).publish().await.expect("the bus is open and has room");
//!     }
//!
//!     let mut logged = [0; 2];
//!     let mut deliveries = core::pin::pin!(readings.stream());
//!     for slot in &mut logged {
//!         let Some(Ok(reading)) = deliveries.next().await else {
//!             unreachable!("the bus is open and its stream yields no error");
//!         };
//!         *slot = reading.payload()[0];
//!         reading.ack().await.expect("the bus settles");
//!     }
//!     connected.shutdown().await?;
//!     Ok(logged)
//! }
//!
//! assert_eq!(embassy_futures::block_on(firmware()), Ok([21, 22]));
//! # }
//! ```

// Without the core's `send` feature the bus is `Rc` behind a no-op lock by design, so no future
// of the local family is `Send`, and the nursery lint that asks for it does not apply here.
#![allow(clippy::future_not_send)]

#[cfg(not(ruststream_alloc))]
mod fixed;
#[cfg(ruststream_alloc)]
mod heap;

#[cfg(not(ruststream_alloc))]
pub use fixed::{
    ClosedLocalMemoryBroker, ConnectedLocalMemoryBroker, LocalMemoryBatch, LocalMemoryBroker,
    LocalMemoryBus, LocalMemoryError, LocalMemoryMessage, LocalMemoryPublish, LocalMemoryPublisher,
    LocalMemorySource, LocalMemorySubscriber,
};
#[cfg(ruststream_alloc)]
pub use heap::{
    ClosedLocalMemoryBroker, ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryError,
    LocalMemoryMessage, LocalMemoryPublish, LocalMemoryPublisher, LocalMemorySource,
    LocalMemorySubscriber,
};

/// Reads the local bus's streams in tests without awaiting them.
///
/// Every step of the bus is synchronous, so a delivery the test expects is already waiting when
/// the stream is polled. A test that awaited it would hang on a broken bus instead of failing.
#[cfg(test)]
mod drive {
    use futures::{FutureExt, Stream, StreamExt};

    /// The next item the stream already holds.
    pub(super) fn waiting<S: Stream + Unpin>(stream: &mut S) -> S::Item {
        stream
            .next()
            .now_or_never()
            .expect("the stream has nothing waiting: the delivery the test expects never arrived")
            .expect("the stream ended where the test expects a delivery")
    }

    /// Whether the stream has ended, rather than yielding an item or waiting.
    pub(super) fn ended<S: Stream + Unpin>(stream: &mut S) -> bool {
        matches!(stream.next().now_or_never(), Some(None))
    }
}

/// The local bus and the contract traits a device service calls it through.
///
/// # Examples
///
/// ```
/// # #[cfg(ruststream_alloc)]
/// # {
/// use ruststream_memory::local::prelude::*;
///
/// /// One glob brings the bus, its descriptor and the traits its methods come from.
/// async fn open(broker: LocalMemoryBroker<4>) -> Result<LocalMemorySubscriber<4>, LocalMemoryError> {
///     let connected = broker.connect().await?;
///     LocalMemorySource::new("sensors/temp").subscribe(&connected).await
/// }
///
/// assert!(embassy_futures::block_on(open(LocalMemoryBroker::new())).is_ok());
/// # }
/// # #[cfg(not(ruststream_alloc))]
/// # {
/// use ruststream_memory::local::prelude::*;
///
/// static BUS: LocalMemoryBus<4> = LocalMemoryBus::new();
///
/// /// One glob brings the bus, its descriptor and the traits its methods come from.
/// async fn open(broker: LocalMemoryBroker<4>) -> Result<LocalMemorySubscriber<4>, LocalMemoryError> {
///     let connected = broker.connect().await?;
///     LocalMemorySource::new("sensors/temp").subscribe(&connected).await
/// }
///
/// assert!(embassy_futures::block_on(open(LocalMemoryBroker::new(&BUS))).is_ok());
/// # }
/// ```
pub mod prelude {
    pub use super::{
        ClosedLocalMemoryBroker, ConnectedLocalMemoryBroker, LocalMemoryBroker, LocalMemoryError,
        LocalMemoryMessage, LocalMemoryPublish, LocalMemoryPublisher, LocalMemorySource,
        LocalMemorySubscriber,
    };
    #[cfg(not(ruststream_alloc))]
    pub use super::{LocalMemoryBatch, LocalMemoryBus};
    pub use ruststream_core::{
        AckError, BatchSubscriber, Broker, ConnectedBroker, IncomingMessage, OutgoingMessage,
        PublishMessageError, PublishPolicy, Publisher, Settle, Subscribe, Subscriber,
        SubscriptionSource,
    };
    #[cfg(ruststream_alloc)]
    pub use ruststream_core::{BytesMut, HeaderMap};
    #[cfg(not(ruststream_alloc))]
    pub use ruststream_core::{FixedBuf, FixedHeaders, Headers, PayloadBuf};
}
