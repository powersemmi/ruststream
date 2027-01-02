//! Message types and the [`IncomingMessage`] trait.

use core::future;
use core::time::Duration;

#[cfg(any(feature = "alloc", feature = "testing"))]
use bytes::Bytes;
#[cfg(feature = "alloc")]
use bytes::BytesMut;
#[cfg(any(feature = "alloc", feature = "testing"))]
use bytes_utils::Str;

#[cfg(feature = "alloc")]
use crate::SerializeHeadersError;
use crate::codec::CodecError;
use crate::{AckError, Headers, MaybeSend, MaybeSendSync, PayloadBuf};

/// An owned snapshot of a message as it travels through the framework.
///
/// `RawMessage` is what a broker's publish log and the test harness hand back: a delivery with
/// its settlement handle dropped, kept for assertions. Broker-specific subscribers expose a
/// richer [`IncomingMessage`] type that wraps the broker's native delivery handle, and that is
/// what a handler receives.
///
/// A build without `alloc` has it for the test harness alone (`testing`), whose publish log keeps
/// its records on the heap while the framework's own paths stay in fixed storage.
#[cfg(any(feature = "alloc", feature = "testing"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMessage {
    name: Str,
    payload: Bytes,
    headers: Headers,
}

#[cfg(any(feature = "alloc", feature = "testing"))]
impl RawMessage {
    /// Constructs a new message for the given name and payload, with no headers.
    ///
    /// The name is a shared buffer: a broker that already holds the delivery's name as a [`Str`]
    /// hands it over without a copy, and cloning the message copies neither name nor payload.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{Bytes, RawMessage, Str};
    ///
    /// /// A broker crate's in-process transport: what it delivers is also what it reports to the
    /// /// test harness as published, with the name buffer shared rather than copied.
    /// struct PublishLog {
    ///     entries: Vec<RawMessage>,
    /// }
    ///
    /// impl PublishLog {
    ///     fn record(&mut self, name: Str, payload: Bytes) {
    ///         self.entries.push(RawMessage::new(name, payload));
    ///     }
    ///
    ///     fn published(&self, name: &str) -> Vec<RawMessage> {
    ///         self.entries
    ///             .iter()
    ///             .filter(|entry| entry.name() == name)
    ///             .cloned()
    ///             .collect()
    ///     }
    /// }
    /// ```
    pub fn new(name: impl Into<Str>, payload: impl Into<Bytes>) -> Self {
        Self {
            name: name.into(),
            payload: payload.into(),
            headers: Headers::new(),
        }
    }

    /// Builder-style setter that replaces the header map.
    #[must_use]
    pub fn with_headers(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }

    /// Returns the name / subject this message was published to.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the message payload as a byte slice.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Returns a clone of the payload bytes. Cheap because `Bytes` is reference-counted.
    #[must_use]
    pub fn payload_bytes(&self) -> Bytes {
        self.payload.clone()
    }

    /// Returns a shared reference to the message headers.
    #[must_use]
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Returns a mutable reference to the message headers.
    pub fn headers_mut(&mut self) -> &mut Headers {
        &mut self.headers
    }
}

/// A message ready to be published: a borrowed destination, a payload in the form its publisher
/// declared, and the header map the publish filled.
///
/// The payload type is the publisher's own declaration ([`Publisher::Payload`]): `&'a [u8]` for a
/// transport that reads the bytes, [`BytesMut`] for one whose client keeps them. It defaults to
/// the lending form, so `OutgoingMessage<'a>` is the message a reading transport receives.
/// [`payload`](Self::payload) reads either, [`into_payload`](Self::into_payload) takes the form
/// itself, and [`into_parts`](Self::into_parts) takes the destination, the payload and the map in
/// one move, nothing copied - what a transport that consumes the message calls.
///
/// [`new`](Self::new) builds one over bytes the caller holds, whichever form the publisher asked
/// for: free where it lends, one copy where it keeps them. A publish that produced the buffer
/// itself - the codec's output - hands it over with [`produced`](Self::produced).
///
/// Without `alloc` the message borrows its header map from where the publish built it, as it
/// borrows the destination: it is a name, the bytes and a pointer wherever it is passed, and the
/// map's fixed room never moves. A message without headers borrows one empty map shared by all.
///
/// [`Publisher::Payload`]: crate::Publisher::Payload
///
/// # Examples
///
/// ```
/// use std::io;
///
/// use ruststream::{Bytes, BytesMut, FromFramework, Headers, OutgoingMessage, Publisher, Take, PublishOutcome, PublishMessageError};
/// # #[derive(Clone)]
/// # struct Client;
/// # impl Client {
/// #     async fn send(
/// #         &self,
/// #         _topic: &str,
/// #         _payload: Bytes,
/// #         _headers: Headers,
/// #     ) -> io::Result<()> {
/// #         Ok(())
/// #     }
/// # }
///
/// /// A transport whose client keeps the message: it takes the buffer, so the framework hands it
/// /// over instead of lending it.
/// #[derive(Clone)]
/// struct ClientPublisher {
///     client: Client,
/// }
///
/// impl Publisher for ClientPublisher {
///     type Payload = Take;
///     type Error = io::Error;
///     type Options = ();
///
///     async fn send<'msg>(
///         &self,
///         msg: OutgoingMessage<'msg, BytesMut>,
///         _options: Option<&()>,
///         _by: FromFramework,
///     ) -> PublishOutcome<'msg, io::Error, Take> {
///         let (topic, payload, headers) = msg.into_parts();
///         self.client
///             .send(topic, payload.freeze(), headers)
///             .await
///             // The client consumed the buffer, so the refusal has no message to return.
///             .map_err(PublishMessageError::new)
///     }
/// }
/// ```
#[derive(Debug, Clone)]
pub struct OutgoingMessage<'a, Payload = &'a [u8]> {
    name: &'a str,
    payload: Payload,
    #[cfg(feature = "alloc")]
    headers: Headers,
    // Every layer of a publish takes the message by value, and a refusal hands it back, so the
    // fixed room stays where it was written and the message carries a pointer to it.
    #[cfg(not(feature = "alloc"))]
    headers: &'a Headers,
}

/// The map every message without headers borrows where there is no heap.
#[cfg(not(feature = "alloc"))]
static NO_HEADERS: Headers = Headers::new();

/// The headers of a message that carries none: an empty map, made for nothing.
#[cfg(feature = "alloc")]
#[inline]
fn no_headers() -> Headers {
    Headers::new()
}

/// The headers of a message that carries none: the one empty map, borrowed.
#[cfg(not(feature = "alloc"))]
#[inline]
fn no_headers() -> &'static Headers {
    &NO_HEADERS
}

// Each form is its three fields and nothing on top: no tag, no padding. The promise is checked
// here rather than left to be measured later.
#[cfg(feature = "alloc")]
const _: () = assert!(
    size_of::<OutgoingMessage<'static>>()
        == size_of::<&str>() + size_of::<&[u8]>() + size_of::<Headers>(),
    "a lent outgoing message is its name, its bytes and its headers",
);
#[cfg(feature = "alloc")]
const _: () = assert!(
    size_of::<OutgoingMessage<'static, PayloadBuf>>()
        == size_of::<&str>() + size_of::<PayloadBuf>() + size_of::<Headers>(),
    "an owned outgoing message is its name, its buffer and its headers",
);
#[cfg(not(feature = "alloc"))]
const _: () = assert!(
    size_of::<OutgoingMessage<'static>>()
        == size_of::<&str>() + size_of::<&[u8]>() + size_of::<&Headers>(),
    "a lent outgoing message is its name, its bytes and a borrow of its headers",
);
#[cfg(not(feature = "alloc"))]
const _: () = assert!(
    size_of::<OutgoingMessage<'static, PayloadBuf>>()
        == size_of::<&str>() + size_of::<PayloadBuf>() + size_of::<&Headers>(),
    "an owned outgoing message is its name, its buffer and a borrow of its headers",
);

impl<'a, Payload> OutgoingMessage<'a, Payload> {
    /// Constructs a new outgoing message over a payload already in the publisher's form, with no
    /// headers.
    ///
    /// What a stage that rebuilds a message uses, so a buffer already handed over is not
    /// downgraded to a borrow on the way.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{BytesMut, FromFramework, Headers, OutgoingMessage, Publisher, Take, PublishOutcome, PublishMessageError};
    ///
    /// /// A publisher that files every message under the tenant's namespace. The buffer the
    /// /// publish handed over moves across as it is, never downgraded to a borrow.
    /// #[derive(Clone)]
    /// struct Namespaced<P> {
    ///     inner: P,
    ///     tenant: String,
    /// }
    ///
    /// impl<P: Publisher<Payload = Take>> Publisher for Namespaced<P> {
    ///     type Payload = Take;
    ///     type Error = P::Error;
    ///     type Options = P::Options;
    ///
    ///     async fn send<'msg>(
    ///         &self,
    ///         msg: OutgoingMessage<'msg, BytesMut>,
    ///         options: Option<&Self::Options>,
    ///         by: FromFramework,
    ///     ) -> PublishOutcome<'msg, Self::Error, Take> {
    ///         let name = format!("{}.{}", self.tenant, msg.name());
    ///         let (_, payload, headers) = msg.into_parts();
    ///         let renamed = OutgoingMessage::with_payload(&name, payload).with_headers(headers);
    ///         // The renamed message is this wrapper's own, so a refusal carries none back.
    ///         self.inner
    ///             .send(renamed, options, by)
    ///             .await
    ///             .map_err(PublishMessageError::without_message)
    ///     }
    ///
    ///     fn base_headers(&self) -> Option<&Headers> {
    ///         self.inner.base_headers()
    ///     }
    ///
    ///     fn carries_headers(&self, destination: &str) -> bool {
    ///         self.inner.carries_headers(&format!("{}.{destination}", self.tenant))
    ///     }
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub fn with_payload(name: &'a str, payload: Payload) -> Self {
        Self::assembled(name, payload, no_headers())
    }

    /// The whole message at once, for a stage that already holds all three parts.
    ///
    /// The builder pair (`with_payload` then `with_headers`) writes the header field twice and
    /// drops the empty map it started from; the publish path assembles enough messages per
    /// delivery for that to be worth avoiding.
    #[inline]
    #[doc(hidden)]
    #[cfg(feature = "alloc")]
    pub fn assembled(name: &'a str, payload: Payload, headers: Headers) -> Self {
        Self {
            name,
            payload,
            headers,
        }
    }

    /// The whole message at once, its map borrowed from where the stage built it.
    #[inline]
    #[doc(hidden)]
    #[cfg(not(feature = "alloc"))]
    pub fn assembled(name: &'a str, payload: Payload, headers: &'a Headers) -> Self {
        Self {
            name,
            payload,
            headers,
        }
    }

    /// Builder-style setter that replaces the header map.
    #[must_use]
    #[cfg(feature = "alloc")]
    pub fn with_headers(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }

    /// Builder-style setter that lends the message a header map.
    ///
    /// The map stays where the caller built it, and the message borrows it for as long as the
    /// message lives, so a publish moves a pointer and never the map's room.
    #[must_use]
    #[cfg(not(feature = "alloc"))]
    pub fn with_headers(mut self, headers: &'a Headers) -> Self {
        self.headers = headers;
        self
    }

    /// Builder-style setter that serializes a typed contract into the headers, one entry per
    /// field (see [`Headers::insert_typed`]). Entries already present under other names are kept.
    ///
    /// # Errors
    ///
    /// Returns [`SerializeHeadersError`] when the value is not a flat struct or string-keyed map.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{
    ///     FromFramework, Headers, OutgoingMessage, PublishMessageError, PublishOutcome, Publisher,
    ///     Take,
    /// };
    /// use ruststream::BytesMut;
    /// use serde::Serialize;
    ///
    /// /// The header contract every message of this layer carries.
    /// #[derive(Serialize)]
    /// struct Origin<'a> {
    ///     service: &'a str,
    ///     shard: u32,
    /// }
    ///
    /// /// A layer that says where a message comes from, on top of the headers it was given.
    /// #[derive(Clone)]
    /// struct Stamped<P>(P);
    ///
    /// impl<P: Publisher<Payload = Take>> Publisher for Stamped<P> {
    ///     type Payload = Take;
    ///     type Error = P::Error;
    ///     type Options = P::Options;
    ///
    ///     async fn send<'msg>(
    ///         &self,
    ///         msg: OutgoingMessage<'msg, BytesMut>,
    ///         options: Option<&Self::Options>,
    ///         by: FromFramework,
    ///     ) -> PublishOutcome<'msg, Self::Error, Take> {
    ///         let origin = Origin { service: "orders", shard: 3 };
    ///         let (name, payload, headers) = msg.into_parts();
    ///         let stamped = OutgoingMessage::produced(name, payload)
    ///             .with_headers(headers)
    ///             .with_typed_headers(&origin)
    ///             .expect("a flat struct is a header contract");
    ///         let sent = self.0.send(stamped, options, by).await;
    ///         sent.map_err(PublishMessageError::without_message)
    ///     }
    ///
    ///     fn base_headers(&self) -> Option<&Headers> {
    ///         self.0.base_headers()
    ///     }
    ///
    ///     fn carries_headers(&self, destination: &str) -> bool {
    ///         self.0.carries_headers(destination)
    ///     }
    /// }
    /// ```
    #[cfg(feature = "alloc")]
    pub fn with_typed_headers<T: serde::Serialize + ?Sized>(
        mut self,
        value: &T,
    ) -> Result<Self, SerializeHeadersError> {
        self.headers.insert_typed(value)?;
        Ok(self)
    }

    /// Returns the name / subject this message will be published to.
    ///
    /// The name is the caller's, not the message's, so it outlives the message: a transport
    /// reads the destination here and then consumes the message for its payload.
    #[inline]
    #[must_use]
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// Returns the payload in the form this publisher declared.
    ///
    /// What a transport calls to send: a lending one gets the slice it reads, a taking one the
    /// buffer it keeps. Publishing takes the message by value, so there is no by-reference
    /// counterpart - a borrow cannot hand a buffer over, so it would have to copy.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::io;
    ///
    /// use ruststream::{Bytes, BytesMut, FromFramework, OutgoingMessage, Publisher, Take, PublishOutcome, PublishMessageError};
    /// # #[derive(Clone)]
    /// # struct Client;
    /// # impl Client {
    /// #     async fn send(&self, _topic: &str, _payload: Bytes) -> io::Result<()> {
    /// #         Ok(())
    /// #     }
    /// # }
    ///
    /// /// A transport that carries no headers: it takes the payload buffer and nothing else.
    /// #[derive(Clone)]
    /// struct BarePublisher {
    ///     client: Client,
    /// }
    ///
    /// impl Publisher for BarePublisher {
    ///     type Payload = Take;
    ///     type Error = io::Error;
    ///     type Options = ();
    ///
    ///     async fn send<'msg>(
    ///         &self,
    ///         msg: OutgoingMessage<'msg, BytesMut>,
    ///         _options: Option<&()>,
    ///         _by: FromFramework,
    ///     ) -> PublishOutcome<'msg, io::Error, Take> {
    ///         let topic = msg.name();
    ///         self.client
    ///             .send(topic, msg.into_payload().freeze())
    ///             .await
    ///             // The client consumed the buffer, so the refusal has no message to return.
    ///             .map_err(PublishMessageError::new)
    ///     }
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub fn into_payload(self) -> Payload {
        self.payload
    }

    /// Returns a shared reference to the headers.
    ///
    /// What a transport that only walks the map reads. One that hands the map on to its client
    /// takes it with [`into_parts`](Self::into_parts) rather than cloning it.
    #[must_use]
    #[cfg(feature = "alloc")]
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Returns the headers, where the publish built them.
    ///
    /// What a transport reads and copies the entries it sends out of.
    #[must_use]
    #[cfg(not(feature = "alloc"))]
    pub const fn headers(&self) -> &Headers {
        self.headers
    }

    /// The destination, the payload and the header map, taken in one move.
    ///
    /// What a transport that consumes the message calls: publishing owns the message, so the
    /// name it was addressed to, the payload in its declared form and the map the transforms
    /// filled all arrive at once, with nothing copied. The name is the caller's, so it outlives
    /// the message it came out of. There is no second consuming accessor to pair this with:
    /// [`into_payload`](Self::into_payload) already ends the message, so a transport that wants
    /// the map as well asks for everything here.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::io;
    ///
    /// use ruststream::{Bytes, BytesMut, FromFramework, Headers, OutgoingMessage, Publisher, Take, PublishOutcome, PublishMessageError};
    /// # #[derive(Clone)]
    /// # struct Client;
    /// # impl Client {
    /// #     async fn send(
    /// #         &self,
    /// #         _topic: &str,
    /// #         _payload: Bytes,
    /// #         _headers: Headers,
    /// #     ) -> io::Result<()> {
    /// #         Ok(())
    /// #     }
    /// # }
    ///
    /// #[derive(Clone)]
    /// struct ClientPublisher {
    ///     client: Client,
    /// }
    ///
    /// impl Publisher for ClientPublisher {
    ///     type Payload = Take;
    ///     type Error = io::Error;
    ///     type Options = ();
    ///
    ///     async fn send<'msg>(
    ///         &self,
    ///         msg: OutgoingMessage<'msg, BytesMut>,
    ///         _options: Option<&()>,
    ///         _by: FromFramework,
    ///     ) -> PublishOutcome<'msg, io::Error, Take> {
    ///         // The destination, the buffer and the map the transforms filled, in one move.
    ///         let (topic, payload, headers) = msg.into_parts();
    ///         self.client
    ///             .send(topic, payload.freeze(), headers)
    ///             .await
    ///             // The client consumed the buffer, so the refusal has no message to return.
    ///             .map_err(PublishMessageError::new)
    ///     }
    /// }
    /// ```
    #[inline]
    #[must_use]
    #[cfg(feature = "alloc")]
    pub fn into_parts(self) -> (&'a str, Payload, Headers) {
        (self.name, self.payload, self.headers)
    }

    /// The destination, the payload and the borrowed header map, taken in one move.
    ///
    /// What a transport that consumes the message calls. The map is the one the publish built,
    /// where it built it: a transport that keeps headers copies the entries it needs out of it.
    #[inline]
    #[must_use]
    #[cfg(not(feature = "alloc"))]
    pub fn into_parts(self) -> (&'a str, Payload, &'a Headers) {
        (self.name, self.payload, self.headers)
    }

    /// The destination, the payload and a header map of the caller's own: the message's map
    /// itself where there is a heap, a copy of the entries and bytes it holds where there is not.
    ///
    /// What a stage that rewrites the message or keeps it past the publish takes.
    #[inline]
    #[must_use]
    #[doc(hidden)]
    pub fn into_owned_parts(self) -> (&'a str, Payload, Headers) {
        #[cfg(feature = "alloc")]
        let headers = self.headers;
        #[cfg(not(feature = "alloc"))]
        let headers = self.headers.clone();
        (self.name, self.payload, headers)
    }
}

impl<'a, Payload: From<&'a [u8]>> OutgoingMessage<'a, Payload> {
    /// Constructs a new outgoing message over bytes the caller holds, with no headers.
    ///
    /// The bytes arrive in the publisher's own form: lent as they are to a transport that reads
    /// them, copied into a buffer of its own for one that keeps them. A publish that produced
    /// the buffer itself hands it over with [`produced`](Self::produced) instead, which copies
    /// nowhere.
    #[inline]
    #[must_use]
    pub fn new(name: &'a str, payload: &'a [u8]) -> Self {
        Self::with_payload(name, Payload::from(payload))
    }
}

#[cfg(feature = "alloc")]
impl<'a> OutgoingMessage<'a, BytesMut> {
    /// Constructs a new outgoing message handing over a buffer just written, with no headers.
    ///
    /// What a publish that produced the payload for a taking transport uses: the buffer travels
    /// as it was written, and whoever takes it decides what to make of it.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{
    ///     BytesMut, FromFramework, Headers, OutgoingMessage, PublishMessageError, PublishOutcome,
    ///     Publisher, Take,
    /// };
    ///
    /// /// A layer that puts the length in front of every payload: it writes a buffer of its own,
    /// /// and that buffer is the one the transport keeps.
    /// #[derive(Clone)]
    /// struct Framed<P>(P);
    ///
    /// impl<P: Publisher<Payload = Take>> Publisher for Framed<P> {
    ///     type Payload = Take;
    ///     type Error = P::Error;
    ///     type Options = P::Options;
    ///
    ///     async fn send<'msg>(
    ///         &self,
    ///         msg: OutgoingMessage<'msg, BytesMut>,
    ///         options: Option<&Self::Options>,
    ///         by: FromFramework,
    ///     ) -> PublishOutcome<'msg, Self::Error, Take> {
    ///         let (name, payload, headers) = msg.into_parts();
    ///         let mut buf = BytesMut::with_capacity(4 + payload.len());
    ///         buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    ///         buf.extend_from_slice(&payload);
    ///         self.0
    ///             .send(OutgoingMessage::produced(name, buf).with_headers(headers), options, by)
    ///             .await
    ///             .map_err(PublishMessageError::without_message)
    ///     }
    ///
    ///     fn base_headers(&self) -> Option<&Headers> {
    ///         self.0.base_headers()
    ///     }
    ///
    ///     fn carries_headers(&self, destination: &str) -> bool {
    ///         self.0.carries_headers(destination)
    ///     }
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub fn produced(name: &'a str, payload: BytesMut) -> Self {
        Self::with_payload(name, payload)
    }
}

impl<Payload: AsRef<[u8]>> OutgoingMessage<'_, Payload> {
    /// Returns the payload to be published.
    #[inline]
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.payload.as_ref()
    }
}

/// What a delivery carries: its payload, its headers and what the broker knows about it.
///
/// Every accessor hands back a borrow. Reading a delivery needs neither `Send` nor `Sync`,
/// so the decode path of a handler input takes `M: IncomingMessage` on either runtime. What
/// the broker does with the delivery afterwards (acknowledge it, give it back) is
/// [`Settle`], which a [`Subscriber`] delivery implements beside this trait.
///
/// # Implementing it
///
/// A client's message usually holds its name, payload and headers as three counted values;
/// a broker's delivery puts them in one block behind one `Arc` and keeps outside it what
/// differs per copy (a log position, an attempt count). A hand-over (a copy per subscriber,
/// a requeue, a replay) then costs one atomic increment instead of three, which a service
/// whose client thread and dispatch task sit on different cores pays on every message.
/// `MemoryBroker` is written that way.
///
/// The three defaulted methods are optional, and a broker that overrides none of them still
/// works with every runtime feature:
///
/// - without [`redelivery_count`](Self::redelivery_count), a `max_attempts(..)` cap reads
///   the `RETRY_COUNT_HEADER` header;
/// - without [`partition_key`](Self::partition_key), keyed workers hand messages out
///   round-robin;
/// - without [`decode_error`](Self::decode_error), every delivery reads as whole.
///
/// [`Subscriber`]: crate::Subscriber
pub trait IncomingMessage {
    /// Returns the raw payload of the message.
    fn payload(&self) -> &[u8];

    /// Returns the headers attached to the message.
    fn headers(&self) -> &Headers;

    /// Returns the routing key the broker partitioned this message by, or `None` when the
    /// message carries no key.
    ///
    /// Defaulted to `None` so existing implementations keep compiling. Brokers whose messages
    /// implement the [`Partitioned`](crate::Partitioned) capability override this to return the
    /// same key, which lets the runtime preserve per-key ordering in keyed workers
    /// (`workers(n, by_key)`) without a `Partitioned` bound on every dispatch path.
    fn partition_key(&self) -> Option<&[u8]> {
        None
    }

    /// How many times the broker has delivered this message, counting this delivery. `None`
    /// where the transport counts nothing.
    ///
    /// Defaulted to `None`, which is the honest answer for a transport with no counter of its
    /// own; the runtime then counts with its own
    /// [`RETRY_COUNT_HEADER`](https://docs.rs/ruststream/latest/ruststream/runtime/constant.RETRY_COUNT_HEADER.html)
    /// alone. A broker whose deliveries carry a count reports it here - `JetStream`'s
    /// `num_delivered`, a claimed Redis stream entry's delivery count, Pulsar's
    /// `redelivery_count`, SQS's `ApproximateReceiveCount`, Pub/Sub's `delivery_attempt`, AMQP
    /// 1.0's `delivery-count` - so that a registration's `max_attempts(..)` cap counts the
    /// broker's own redeliveries rather than only the copies this process published. The first
    /// delivery of a message answers `1`.
    ///
    /// A subscription that declares [`Counted`](crate::Counted) copies promises this count after
    /// an immediate retry and after a delayed one. A cap does not read a count reported in a mode
    /// whose [`CountsDeliveries::uncounted`](crate::CountsDeliveries::uncounted) says it keeps
    /// none.
    ///
    /// Where the transport counts, this count is the only one a cap reads: it and the framework's
    /// header are never added or mixed. A transport whose own wait queue brings a message back as
    /// a new entry starts the count over, so that mode does not count. Either hold the original
    /// delivery through the delay, so that the count keeps growing, or name the mode in
    /// [`CountsDeliveries::uncounted`](crate::CountsDeliveries::uncounted) and bring the message
    /// back with the retry header advanced.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{Headers, IncomingMessage};
    ///
    /// struct Delivered {
    ///     payload: Vec<u8>,
    ///     headers: Headers,
    ///     delivered: u64,
    /// }
    ///
    /// impl IncomingMessage for Delivered {
    ///     fn payload(&self) -> &[u8] {
    ///         &self.payload
    ///     }
    ///     fn headers(&self) -> &Headers {
    ///         &self.headers
    ///     }
    ///     fn redelivery_count(&self) -> Option<u64> {
    ///         Some(self.delivered)
    ///     }
    /// }
    /// ```
    fn redelivery_count(&self) -> Option<u64> {
        None
    }

    /// The error the broker met while reading this delivery, or `None` when it read the
    /// delivery whole.
    ///
    /// A broker that reads a delivery into a value itself, such as a database queue reading a
    /// row through its driver, can fail where no codec runs: a column whose type differs from
    /// the field's. It reports that error here. The runtime asks before it materializes the
    /// handler's input, on every input lane and for each delivery of a batch, and settles a
    /// delivery that reports an error by the subscription's decode-failure policy
    /// ([`on_failure(decode =
    /// ..)`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.FailurePolicies.html)),
    /// as it settles a payload that does not decode: the handler does not run, and the warning
    /// names the subscription, the message type and the error.
    ///
    /// A batch that lends its values as one slice ([`CarriesBatch`](crate::CarriesBatch)) has
    /// no value for such a delivery: the body reads the slice before the runtime reaches the
    /// deliveries, so the batch puts the delivery past the end of the slice, with the
    /// deliveries whose value is gone.
    ///
    /// Defaulted to `None`, which costs a broker that keeps it nothing: the check compiles to a
    /// constant and folds away. A broker that overrides it pays one branch per delivery.
    ///
    /// # Examples
    ///
    /// A queue table's delivery keeps the row its driver read, or the error the driver met:
    ///
    /// ```
    /// use std::str;
    ///
    /// use ruststream::codec::CodecError;
    /// use ruststream::{Carries, Headers, IncomingMessage};
    ///
    /// /// One row of the queue table.
    /// struct SendEmail {
    ///     to: String,
    /// }
    ///
    /// /// A claimed row: the bytes the table stores, and the row read from them or the error met
    /// /// reading it.
    /// struct Claimed {
    ///     bytes: Vec<u8>,
    ///     headers: Headers,
    ///     row: Result<SendEmail, CodecError>,
    /// }
    ///
    /// impl Claimed {
    ///     /// Reads the row the way the driver does: the recipient column holds text.
    ///     fn read(bytes: Vec<u8>, headers: Headers) -> Self {
    ///         let row = str::from_utf8(&bytes)
    ///             .map(|to| SendEmail { to: to.to_owned() })
    ///             .map_err(|err| CodecError::Decode(Box::new(err)));
    ///         Self { bytes, headers, row }
    ///     }
    /// }
    ///
    /// impl Carries<SendEmail> for Claimed {
    ///     fn carried(&self) -> Option<&SendEmail> {
    ///         self.row.as_ref().ok()
    ///     }
    /// }
    ///
    /// impl IncomingMessage for Claimed {
    ///     fn payload(&self) -> &[u8] {
    ///         &self.bytes
    ///     }
    ///     fn headers(&self) -> &Headers {
    ///         &self.headers
    ///     }
    ///     fn decode_error(&self) -> Option<&CodecError> {
    ///         self.row.as_ref().err()
    ///     }
    /// }
    ///
    /// // A recipient that is not text: the runtime settles this claim by the decode policy.
    /// let claimed = Claimed::read(vec![0xff, 0xfe], Headers::new());
    /// assert!(claimed.decode_error().is_some());
    /// ```
    fn decode_error(&self) -> Option<&CodecError> {
        None
    }
}

/// The settlement of a delivery: acknowledge it, or give it back.
///
/// A delivery implements [`IncomingMessage`] for what it carries and this trait for what
/// the broker does with it once the handler is done. Consumers call either [`ack`] or
/// [`nack`] exactly once, and the consuming `self` receiver makes a double settlement a
/// compile-time error. A delivery is `Send + Sync` with the tokio or the compio runner in the
/// build, and need not be without them, so a broker whose deliveries hold `Rc` or `RefCell` implements this
/// same trait for the embedded runner.
///
/// The two delayed-redelivery methods are optional, and a broker that overrides none of
/// them still works with every runtime feature:
///
/// - without [`supports_nack_after`](Self::supports_nack_after) and
///   [`nack_after`](Self::nack_after), the runtime runs `retry_after` itself: it drops the
///   delivery and, after the delay, publishes a copy through the registration's retry
///   publisher with an incremented
///   [`RETRY_COUNT_HEADER`](https://docs.rs/ruststream/latest/ruststream/runtime/constant.RETRY_COUNT_HEADER.html),
///   to the address the subscription reports
///   ([`RedeliveryAddressed`](crate::RedeliveryAddressed)).
///
/// The two are a pair: the runtime asks `supports_nack_after` first, so a `nack_after`
/// overridden alone is never called.
///
/// A broker may honour a delay with a copy of its own (a wait queue behind a dead-letter
/// exchange, a retry topic). It increments `RETRY_COUNT_HEADER` on that copy where a cap reads
/// the header: where the transport counts nothing, or in a mode
/// [`CountsDeliveries::uncounted`](crate::CountsDeliveries::uncounted) names. A transport that
/// counts starts over on such a copy, because it is a new message, so a subscription delayed this
/// way is in a mode of the second kind.
///
/// # Cancel safety
///
/// Implementations must document whether [`ack`] and [`nack`] are cancel-safe. If a future
/// is dropped before completion, the broker may treat the message as still pending, leading
/// to redelivery once the visibility timeout expires.
///
/// # Examples
///
/// ```
/// use ruststream::{AckError, Headers, IncomingMessage, Settle};
///
/// struct Delivered {
///     payload: Vec<u8>,
///     headers: Headers,
/// }
///
/// impl IncomingMessage for Delivered {
///     fn payload(&self) -> &[u8] {
///         &self.payload
///     }
///     fn headers(&self) -> &Headers {
///         &self.headers
///     }
/// }
///
/// impl Settle for Delivered {
///     async fn ack(self) -> Result<(), AckError> {
///         Ok(())
///     }
///     async fn nack(self, _requeue: bool) -> Result<(), AckError> {
///         Ok(())
///     }
/// }
/// ```
///
/// [`ack`]: Self::ack
/// [`nack`]: Self::nack
pub trait Settle: IncomingMessage + MaybeSendSync {
    /// Acknowledges successful processing. Consumes the message handle.
    ///
    /// # Errors
    ///
    /// Returns [`AckError`] when the broker rejects the acknowledgement, the operation times
    /// out, or acknowledgement is not supported by this transport.
    fn ack(self) -> impl Future<Output = Result<(), AckError>> + MaybeSend;

    /// Negatively acknowledges the message. When `requeue` is `true` the broker should
    /// redeliver according to its own retry policy; when `false` it should drop or dead-letter
    /// the message.
    ///
    /// # Errors
    ///
    /// Returns [`AckError`] under the same conditions as [`ack`].
    ///
    /// [`ack`]: Self::ack
    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> + MaybeSend;

    /// Reports whether this transport can honor [`nack_after`](Self::nack_after) natively.
    ///
    /// Defaulted to `false`: a transport without native delayed redelivery cannot hold a
    /// message back for `delay` on its own. The runtime reads this BEFORE settling a
    /// [`retry_after`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.HandlerOutcome.html#method.retry_after)
    /// outcome: when it returns `true` the runtime calls [`nack_after`](Self::nack_after) and
    /// trusts the broker timer; when it returns `false` the runtime applies its broker-agnostic
    /// deferred-republish fallback instead, or, on a [`BrokerMoves`](crate::BrokerMoves)
    /// subscription, requeues at once and logs that the delay is dropped. Brokers
    /// with native delayed redelivery (`JetStream` `NAK` with delay, a durable delayed queue)
    /// override this to `true` and override `nack_after`.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{AckError, Headers, IncomingMessage, Settle};
    ///
    /// struct CoreMessage {
    ///     payload: Vec<u8>,
    ///     headers: Headers,
    /// }
    ///
    /// impl IncomingMessage for CoreMessage {
    ///     fn payload(&self) -> &[u8] {
    ///         &self.payload
    ///     }
    ///     fn headers(&self) -> &Headers {
    ///         &self.headers
    ///     }
    /// }
    ///
    /// impl Settle for CoreMessage {
    ///     async fn ack(self) -> Result<(), AckError> {
    ///         Ok(())
    ///     }
    ///     async fn nack(self, _requeue: bool) -> Result<(), AckError> {
    ///         Ok(())
    ///     }
    ///     // No native delayed redelivery: keep the default, opting into the runtime fallback.
    /// }
    /// ```
    fn supports_nack_after(&self) -> bool {
        false
    }

    /// Negatively acknowledges the message, asking the broker to redeliver it no sooner than
    /// `delay` from now.
    ///
    /// The default returns [`AckError::Unsupported`]: a transport without native delayed
    /// redelivery cannot honor the delay, and the default reports that honestly rather than
    /// silently degrading to an immediate `nack(true)`. The runtime never relies on this
    /// default to honor a delay; it checks [`supports_nack_after`](Self::supports_nack_after)
    /// first and only calls `nack_after` when that is `true`, otherwise running the fallback
    /// described there. Brokers with native delayed redelivery override both
    /// methods.
    ///
    /// # Errors
    ///
    /// Returns [`AckError::Unsupported`] by default. Overrides return [`AckError`] under the
    /// same conditions as [`nack`](Self::nack).
    fn nack_after(self, delay: Duration) -> impl Future<Output = Result<(), AckError>> + MaybeSend
    where
        Self: Sized,
    {
        let _ = delay;
        future::ready(Err(AckError::Unsupported))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(feature = "alloc"))]
    use core::ptr;
    use std::string::String;
    use std::vec;
    use std::vec::Vec;

    // The parent module defines both flavors of the trait, so a method call on a concrete
    // delivery here names the one it means.
    use super::*;
    #[cfg(not(feature = "alloc"))]
    use crate::HeadersFull;

    #[test]
    #[cfg(any(feature = "alloc", feature = "testing"))]
    fn raw_message_construction() {
        let msg = RawMessage::new("name.a", b"payload".as_slice());
        assert_eq!(msg.name(), "name.a");
        assert_eq!(msg.payload(), b"payload");
        assert_eq!(*msg.headers(), Headers::new());
    }

    #[test]
    #[cfg(any(feature = "alloc", feature = "testing"))]
    fn raw_message_with_headers() {
        let mut headers = Headers::new();
        headers.insert("X-Tenant", "acme");

        let msg = RawMessage::new("name.a", Bytes::from_static(b"data")).with_headers(headers);
        assert_eq!(msg.headers().get_str("x-tenant"), Some("acme"));
    }

    #[test]
    fn outgoing_message_holds_borrows() {
        let name = String::from("orders");
        let payload = vec![1u8, 2, 3];

        // The form a publisher declares picks the payload type; a message built for nobody in
        // particular names the lending one.
        let msg: OutgoingMessage<'_> = OutgoingMessage::new(&name, &payload);
        assert_eq!(msg.name(), "orders");
        assert_eq!(msg.payload(), &[1, 2, 3]);
    }

    // Every layer of a publish takes the message by value, and a refused publish hands it back in
    // its outcome, so without a heap the fixed header room would travel with each of those moves.
    #[test]
    #[cfg(not(feature = "alloc"))]
    fn an_outgoing_message_without_alloc_is_its_name_its_bytes_and_a_borrow_of_its_headers() {
        assert_eq!(
            size_of::<OutgoingMessage<'_>>(),
            size_of::<&str>() + size_of::<&[u8]>() + size_of::<&Headers>()
        );
    }

    #[test]
    #[cfg(not(feature = "alloc"))]
    fn an_outgoing_message_without_alloc_lends_the_map_its_caller_built() -> Result<(), HeadersFull>
    {
        let mut headers = Headers::new();
        headers.insert("trace", "t1")?;
        let msg = OutgoingMessage::with_payload("orders", b"x".as_slice()).with_headers(&headers);
        assert!(ptr::eq(msg.headers(), &headers));

        // A stage that keeps the message past the publish takes a map of its own.
        let (_, _, owned) = msg.clone().into_owned_parts();
        assert_eq!(owned, headers);
        let (name, payload, lent) = msg.into_parts();
        assert_eq!((name, payload), ("orders", b"x".as_slice()));
        assert!(ptr::eq(lent, &headers));

        let bare = OutgoingMessage::with_payload("orders", b"x".as_slice());
        assert!(bare.headers().is_empty());
        Ok(())
    }

    #[test]
    #[cfg(any(feature = "alloc", feature = "testing"))]
    fn raw_message_payload_bytes_and_headers_mut() {
        let mut msg = RawMessage::new("n", b"data".as_slice());
        assert_eq!(msg.payload_bytes(), Bytes::from_static(b"data"));
        msg.headers_mut().insert("k", "v");
        assert_eq!(msg.headers().get_str("k"), Some("v"));
    }

    #[tokio::test]
    async fn incoming_message_defaults_apply_without_override() {
        use std::future::ready;

        use crate::AckError;

        // A minimal IncomingMessage that overrides nothing optional, pinning the trait defaults
        // (the in-memory and broker impls override them). It is the one place the defaults are
        // visible, because every broker in the workspace overrides them; the "Implementing it"
        // section of the `IncomingMessage` docs states what each default answers.
        struct Stub {
            payload: Vec<u8>,
            headers: Headers,
        }

        impl IncomingMessage for Stub {
            fn payload(&self) -> &[u8] {
                &self.payload
            }

            fn headers(&self) -> &Headers {
                &self.headers
            }
        }

        impl Settle for Stub {
            fn ack(self) -> impl Future<Output = Result<(), AckError>> {
                ready(Ok(()))
            }

            fn nack(self, _requeue: bool) -> impl Future<Output = Result<(), AckError>> {
                ready(Ok(()))
            }
        }

        let stub = Stub {
            payload: b"body".to_vec(),
            headers: Headers::new(),
        };
        assert_eq!(IncomingMessage::payload(&stub), b"body");
        // The default partition_key is None (no key).
        assert!(IncomingMessage::partition_key(&stub).is_none());
        // The default reports no decode error, so the runtime reads every delivery itself.
        assert!(IncomingMessage::decode_error(&stub).is_none());
        // The default reports no native delayed redelivery, so the runtime uses its fallback.
        assert!(!Settle::supports_nack_after(&stub));
        // The default nack_after signals "not honored" rather than silently degrading.
        assert!(matches!(
            Settle::nack_after(stub, Duration::from_secs(1)).await,
            Err(AckError::Unsupported)
        ));
    }
}
