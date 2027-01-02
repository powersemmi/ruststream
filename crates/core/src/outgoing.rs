//! The outgoing message the publish path carries: a destination, a payload and the headers.

#[cfg(feature = "alloc")]
use alloc::borrow::Cow;
#[cfg(feature = "alloc")]
use alloc::string::String;
use core::fmt::{self, Display, Formatter};
use core::hash::{Hash, Hasher};
use core::mem;
use core::ops::Deref;

#[cfg(feature = "alloc")]
use bytes::Bytes;
#[cfg(feature = "alloc")]
use bytes_utils::Str;

#[cfg(not(feature = "alloc"))]
use crate::BufferFull;
#[cfg(not(feature = "alloc"))]
use crate::refusal::Destination;
use crate::{Headers, PayloadBuf};

/// A mutable outgoing message flowing through the publish pipeline.
///
/// The [`name`](Self::name) is an [`OutgoingName`], which carries a destination from any of the
/// three places one comes from without copying it: the macro reply path borrows a string literal
/// (`reply_name(&self) -> &str`), a computed name moves in owned, and a name read off the
/// delivery being answered arrives as the delivery's own buffer. The payload behaves the same
/// way: codec output moves in whole, a rebuilt message carries the buffer it was handed or lends
/// the bytes it was lent, and the first [`payload_mut`](Self::payload_mut) or
/// [`set_payload`](Self::set_payload) is what makes the buffer this message's own. Middleware may
/// change the name, transform the payload, and enrich the [`headers`](Self::headers_mut) before
/// the message is sent.
#[derive(Debug, Clone)]
pub struct Outgoing<'a> {
    name: OutgoingName<'a>,
    payload: Payload<'a>,
    headers: Headers,
    copy: bool,
    /// What the publisher answered for [`name`](Self::name), once a publish layer asked.
    destination_headers: Option<bool>,
    /// Whether the publisher's constant headers are under this message's own, `None` where it
    /// has none. It outlives a rename, unlike the answer for the name.
    base_laid: Option<bool>,
}

/// The owned form of a destination name: a `String` with `alloc`, a string of a fixed room
/// without.
#[cfg(feature = "alloc")]
pub type OwnedName = String;
/// The owned form of a destination name: a `String` with `alloc`, a string of a fixed room
/// without.
#[cfg(not(feature = "alloc"))]
pub type OwnedName = Destination;

/// The destination of an [`Outgoing`]: a borrow, an owned string, or a shared buffer.
///
/// Each form is a place a name comes from, and none of them copies it. A literal at a mount site
/// borrows for the length of the publish call. A name built per delivery moves in owned. A name
/// the delivery already carries - the queue an AMQP request named in its `reply-to` header, a
/// `ROUTER` peer identity - arrives as the buffer it was read from, through
/// [`Headers::get_shared`] and [`Str`], so a transform that answers where the request asked
/// allocates nothing.
///
/// Every one of those forms converts, so [`Outgoing::set_name`] takes the name as the call site
/// has it.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use ruststream::runtime::{Outgoing, OutgoingName, PublishContext};
/// use serde::{Deserialize, Serialize};
///
/// /// Each tenant reads its answers from a queue of its own. The name is built per delivery and
/// /// moves in owned; a name the request carried would arrive as its own buffer instead.
/// #[derive(Clone)]
/// struct PerTenant;
///
/// impl<C, Options> PublishTransform<ForReply<C>, Options> for PerTenant {
///     type Destination = Names;
///
///     fn apply(
///         &self,
///         out: &mut Outgoing<'_>,
///         _options: &mut Option<Options>,
///         cx: &PublishContext<'_, C>,
///     ) {
///         if let Some(tenant) = cx.headers().get_str("x-tenant") {
///             out.set_name(OutgoingName::from(format!("answers.{tenant}")));
///         }
///     }
/// }
///
/// #[derive(Deserialize)]
/// struct Request {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Answer {
///     id: u64,
/// }
///
/// #[subscriber("requests", reply("answers"))]
/// async fn answer(request: &Request) -> Answer {
///     Answer { id: request.id }
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("answers", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(answer).out_reply(Publish).transform(PerTenant)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone)]
pub enum OutgoingName<'a> {
    /// A name valid as long as the publish call is: a literal, or a slice of something the caller
    /// keeps alive.
    Borrowed(&'a str),
    /// A name built for this message.
    Owned(OwnedName),
    /// A name sharing a buffer with whatever produced it, counted by reference.
    #[cfg(feature = "alloc")]
    Shared(Str),
}

impl OutgoingName<'_> {
    /// The name as a string slice.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::{Bytes, Str};
    /// use ruststream::runtime::OutgoingName;
    ///
    /// assert_eq!(OutgoingName::from("orders").as_str(), "orders");
    ///
    /// // The form a transform builds reads the same: the bytes are checked once, not copied.
    /// let shared = OutgoingName::from(Str::try_from(Bytes::from_static(b"orders"))?);
    /// assert_eq!(shared.as_str(), "orders");
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(name) => name,
            Self::Owned(name) => name,
            #[cfg(feature = "alloc")]
            Self::Shared(name) => name,
        }
    }
}

impl Deref for OutgoingName<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for OutgoingName<'_> {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Display for OutgoingName<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// The three forms are three ways to hold one name, so equality and hashing read the name and
// never the form it came in.
impl PartialEq for OutgoingName<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for OutgoingName<'_> {}

impl Hash for OutgoingName<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl<'a> From<&'a str> for OutgoingName<'a> {
    fn from(name: &'a str) -> Self {
        Self::Borrowed(name)
    }
}

impl From<OwnedName> for OutgoingName<'_> {
    fn from(name: OwnedName) -> Self {
        Self::Owned(name)
    }
}

#[cfg(feature = "alloc")]
impl From<Str> for OutgoingName<'_> {
    fn from(name: Str) -> Self {
        Self::Shared(name)
    }
}

#[cfg(feature = "alloc")]
impl<'a> From<Cow<'a, str>> for OutgoingName<'a> {
    fn from(name: Cow<'a, str>) -> Self {
        match name {
            Cow::Borrowed(name) => Self::Borrowed(name),
            Cow::Owned(name) => Self::Owned(name),
        }
    }
}

/// An [`Outgoing`] payload: the bytes as they arrived, until something writes to them.
///
/// The [`Cow`] of the payload position, over the three places the bytes can be. A publish whose
/// stages only read it - which every transform that stamps a header or a setting does - travels
/// on the buffer that is already there, and the copy happens where a stage actually asks to
/// write.
// A fixed buffer sits inline beside a borrow, by design: there is no heap to hold it.
#[cfg_attr(not(feature = "alloc"), allow(clippy::large_enum_variant))]
#[derive(Debug, Clone)]
pub(crate) enum Payload<'a> {
    /// The caller's bytes, valid as long as the message is.
    Lent(&'a [u8]),
    /// A buffer of this message's own: codec output, or the copy a write asked for.
    Owned(PayloadBuf),
    /// Nothing: the transport took the buffer and did not give it back.
    Consumed,
}

impl Payload<'_> {
    /// The bytes, wherever they live.
    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Lent(bytes) => bytes,
            Self::Owned(buf) => buf,
            Self::Consumed => &[],
        }
    }

    /// The buffer, making it this message's own on the first call.
    #[cfg(feature = "alloc")]
    fn to_mut(&mut self) -> &mut PayloadBuf {
        match *self {
            Self::Lent(bytes) => *self = Self::Owned(PayloadBuf::from(bytes)),
            Self::Consumed => *self = Self::Owned(PayloadBuf::new()),
            Self::Owned(_) => {}
        }
        self.owned_buf()
    }

    // The branch above leaves nothing lent or consumed, which the borrow checker cannot carry
    // across a match; `Cow::to_mut` in the standard library is written the same way.
    fn owned_buf(&mut self) -> &mut PayloadBuf {
        match self {
            Self::Owned(buf) => buf,
            Self::Lent(_) | Self::Consumed => unreachable!(),
        }
    }

    /// The owned buffer, filled with a copy of the lent bytes first. The buffer is a fixed one
    /// without `alloc`, so a copy that does not fit is refused.
    #[cfg(not(feature = "alloc"))]
    fn to_mut(&mut self) -> Result<&mut PayloadBuf, BufferFull> {
        match *self {
            Self::Lent(bytes) => *self = Self::Owned(PayloadBuf::try_from(bytes)?),
            Self::Consumed => *self = Self::Owned(PayloadBuf::new()),
            Self::Owned(_) => {}
        }
        Ok(self.owned_buf())
    }
}

impl<'a> Outgoing<'a> {
    /// Creates an outgoing message with no headers.
    ///
    /// Pass a `&str` (a borrowed destination, the no-allocation case), a `String` (a computed
    /// owned one) or a [`Str`] (a buffer something else already holds) for `name`; pass a
    /// [`PayloadBuf`] (codec output moves in) or a `&[u8]` for the payload.
    #[must_use]
    pub fn new(name: impl Into<OutgoingName<'a>>, payload: impl Into<PayloadBuf>) -> Self {
        Self {
            name: name.into(),
            payload: Payload::Owned(payload.into()),
            headers: Headers::new(),
            copy: false,
            destination_headers: None,
            base_laid: None,
        }
    }

    /// The same over a payload in the form it arrived in: what a publish stage rebuilding a
    /// message starts from, so a message nothing writes to is never copied and a buffer an
    /// earlier stage handed over is not downgraded to a borrow here.
    #[inline]
    pub(crate) fn rebuilding(
        name: impl Into<OutgoingName<'a>>,
        payload: Payload<'a>,
        headers: Headers,
    ) -> Self {
        Self {
            name: name.into(),
            payload,
            headers,
            copy: false,
            destination_headers: None,
            base_laid: None,
        }
    }

    /// Marks a retry copy or a dead letter: it leaves without headers where its destination keeps
    /// none, whatever a publish layer wrote. Machinery.
    #[doc(hidden)]
    pub const fn mark_copy(&mut self) {
        self.copy = true;
    }

    /// Whether this is a retry copy or a dead letter. Machinery.
    #[doc(hidden)]
    #[must_use]
    pub const fn is_copy(&self) -> bool {
        self.copy
    }

    /// Whether the destination keeps headers: `ask` answers for the name once, and the answer
    /// holds until [`set_name`](Self::set_name). Machinery.
    #[doc(hidden)]
    pub fn destination_keeps_headers(&mut self, ask: impl FnOnce(&str) -> bool) -> bool {
        if let Some(answer) = self.destination_headers {
            return answer;
        }
        let answer = ask(&self.name);
        self.destination_headers = Some(answer);
        answer
    }

    /// Records what the publisher's constants did for this message: the answer it gave for the
    /// name holds for [`destination_keeps_headers`](Self::destination_keeps_headers) too.
    /// Machinery.
    #[doc(hidden)]
    pub const fn seed_base(&mut self, laid: Option<bool>) {
        self.base_laid = laid;
        if laid.is_some() {
            self.destination_headers = laid;
        }
    }

    /// Whether the publisher's constants already agree with the name the message leaves for: it
    /// has none, or the answer they followed is still the one for the name. Machinery.
    #[doc(hidden)]
    #[must_use]
    pub fn base_settled(&self) -> bool {
        self.base_laid.is_none() || self.base_laid == self.destination_headers
    }

    /// Whether the publisher's constants are under this message's headers. Machinery.
    #[doc(hidden)]
    #[must_use]
    pub const fn base_laid(&self) -> Option<bool> {
        self.base_laid
    }

    /// The destination name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Sets the destination name.
    ///
    /// A literal or a borrow costs nothing, a computed `String` moves in, and a [`Str`] read off
    /// the delivery shares its buffer rather than copying out of it.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// use ruststream::runtime::{Outgoing, PublishContext};
    /// use serde::{Deserialize, Serialize};
    ///
    /// /// Sends each answer to the inbox its request named, or to a per-tenant queue when it named
    /// /// none: the header's buffer moves in shared, the computed name moves in owned.
    /// #[derive(Clone)]
    /// struct ToInbox;
    ///
    /// impl<C, Options> PublishTransform<ForReply<C>, Options> for ToInbox {
    ///     type Destination = Names;
    ///
    ///     fn apply(
    ///         &self,
    ///         out: &mut Outgoing<'_>,
    ///         _options: &mut Option<Options>,
    ///         cx: &PublishContext<'_, C>,
    ///     ) {
    ///         if let Some(inbox) = cx
    ///             .headers()
    ///             .get_shared("reply-to")
    ///             .and_then(|v| Str::try_from(v).ok())
    ///         {
    ///             out.set_name(inbox);
    ///         } else if let Some(tenant) = cx.headers().get_str("x-tenant") {
    ///             out.set_name(format!("answers.{tenant}"));
    ///         }
    ///     }
    /// }
    ///
    /// #[derive(Deserialize)]
    /// struct Request {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Answer {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("requests", reply("answers"))]
    /// async fn answer(request: &Request) -> Answer {
    ///     Answer { id: request.id }
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("answers", "0.1.0")).with_broker(
    ///         MemoryBroker::new(),
    ///         |b| {
    ///             b.include(answer).out_reply(Publish).transform(ToInbox)
    ///         },
    ///     )
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn set_name(&mut self, name: impl Into<OutgoingName<'a>>) {
        self.name = name.into();
        self.destination_headers = None;
    }

    /// The payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.payload.as_slice()
    }

    /// The payload bytes, mutably (for envelope wrapping).
    ///
    /// A message that is still lending the bytes it was built from copies them here, once.
    #[cfg(feature = "alloc")]
    pub fn payload_mut(&mut self) -> &mut PayloadBuf {
        self.payload.to_mut()
    }

    /// Mutable access to the payload buffer, copying lent bytes into it first.
    ///
    /// # Errors
    ///
    /// [`BufferFull`] when lent bytes do not fit the fixed buffer of a build without `alloc`.
    #[cfg(not(feature = "alloc"))]
    pub fn payload_mut(&mut self) -> Result<&mut PayloadBuf, BufferFull> {
        self.payload.to_mut()
    }

    /// Replaces the payload.
    pub fn set_payload(&mut self, payload: impl Into<PayloadBuf>) {
        self.payload = Payload::Owned(payload.into());
    }

    /// The payload as a buffer of its own, taken out for a message that leaves to a transport
    /// which keeps it.
    ///
    /// The buffer the stages wrote moves into the outgoing message instead of being lent to it;
    /// bytes the pipeline only carried are copied here, because the transport keeps what it is
    /// handed. The `Outgoing` is dead at that point - the terminal holds the only borrow of it
    /// for the rest of the publish - so what it is left holding is never read again.
    #[inline]
    #[cfg(feature = "alloc")]
    pub(crate) fn take_payload(&mut self) -> PayloadBuf {
        match mem::replace(&mut self.payload, Payload::Lent(&[])) {
            Payload::Lent(bytes) => PayloadBuf::from(bytes),
            Payload::Owned(buf) => buf,
            Payload::Consumed => PayloadBuf::new(),
        }
    }

    #[inline]
    #[cfg(not(feature = "alloc"))]
    pub(crate) fn take_payload(&mut self) -> Result<PayloadBuf, BufferFull> {
        match mem::replace(&mut self.payload, Payload::Lent(&[])) {
            Payload::Lent(bytes) => PayloadBuf::try_from(bytes),
            Payload::Owned(buf) => Ok(buf),
            Payload::Consumed => Ok(PayloadBuf::new()),
        }
    }

    /// The buffer this message owns, frozen and taken out, or `None` while it only lends the
    /// bytes it was built from.
    ///
    /// What a stage that reads a refused message back calls: the buffer moves out without a
    /// copy, and bytes that live with the lender are left for the lender to take.
    #[doc(hidden)]
    #[cfg(feature = "alloc")]
    pub fn take_owned_payload(&mut self) -> Option<Bytes> {
        match &mut self.payload {
            Payload::Lent(_) | Payload::Consumed => None,
            Payload::Owned(buf) => Some(mem::take(buf).freeze()),
        }
    }

    #[doc(hidden)]
    #[cfg(not(feature = "alloc"))]
    pub fn take_owned_payload(&mut self) -> Option<PayloadBuf> {
        match &mut self.payload {
            Payload::Lent(_) | Payload::Consumed => None,
            Payload::Owned(buf) => Some(mem::take(buf)),
        }
    }

    /// Marks the message as one a transport consumed and did not give back: the payload and the
    /// headers are gone, and [`is_consumed`](Self::is_consumed) says so.
    #[doc(hidden)]
    pub fn consume(&mut self) {
        self.payload = Payload::Consumed;
        self.headers = Headers::new();
    }

    /// Whether a transport consumed the message and did not give it back.
    ///
    /// What a stage that reads a refused message back asks, to tell a payload that is empty from
    /// one that is gone.
    #[doc(hidden)]
    #[must_use]
    pub const fn is_consumed(&self) -> bool {
        matches!(self.payload, Payload::Consumed)
    }

    /// The outgoing headers.
    #[must_use]
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// The outgoing headers, mutably.
    pub fn headers_mut(&mut self) -> &mut Headers {
        &mut self.headers
    }

    /// The name, the payload and the header map, taken apart.
    ///
    /// What a stage that owns its message calls on the way out: whatever the transforms wrote
    /// moves on rather than being copied on, and the spent value is not held across the send.
    #[inline]
    pub(crate) fn into_parts(self) -> (OutgoingName<'a>, Payload<'a>, Headers) {
        (self.name, self.payload, self.headers)
    }

    /// The headers, taken out for the message that leaves.
    ///
    /// The terminal calls this beside [`take_payload`](Self::take_payload) and for the same
    /// reason: the map the transforms filled moves into the outgoing message instead of being
    /// cloned into it, and what the dead `Outgoing` is left holding is never read again.
    #[inline]
    #[cfg(feature = "alloc")]
    pub(crate) fn take_headers(&mut self) -> Headers {
        mem::take(&mut self.headers)
    }
}

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use std::borrow::{Cow, ToOwned};
    use std::collections::HashSet;
    use std::format;
    use std::string::ToString;

    use bytes::BytesMut;
    use bytes_utils::Str;

    use super::{Outgoing, OutgoingName, Payload};
    use crate::{Headers, Lend, PayloadForm};

    #[test]
    fn borrowed_name_is_not_owned() {
        // The macro-reply hot path passes a string literal: it must stay borrowed (no alloc),
        // which is the whole point of the three forms.
        let out = Outgoing::new("orders.created", b"payload".as_slice());
        assert!(matches!(out.name, OutgoingName::Borrowed(_)));
        assert_eq!(out.name(), "orders.created");
        assert_eq!(out.payload(), b"payload");
    }

    #[test]
    fn owned_name_moves_in() {
        let computed = format!("orders.{}", 42);
        let out = Outgoing::new(computed, BytesMut::from(&b"x"[..]));
        assert!(matches!(out.name, OutgoingName::Owned(_)));
        assert_eq!(out.name(), "orders.42");
    }

    #[test]
    fn a_shared_name_keeps_the_buffer_it_was_read_from() {
        // What a transform naming a destination off the delivery hands over: the header's own
        // buffer, so the name costs a reference count and no copy.
        let mut headers = Headers::new();
        headers.insert("reply-to", "replies.inbox");
        let shared = Str::try_from(headers.get_shared("reply-to").expect("the header is there"))
            .expect("the address is UTF-8");

        let mut out = Outgoing::new("answers", b"{}".as_slice());
        out.set_name(shared);
        assert!(matches!(out.name, OutgoingName::Shared(_)));
        assert_eq!(out.name(), "replies.inbox");
    }

    #[test]
    fn the_three_name_forms_read_as_one_name() {
        let borrowed = OutgoingName::from("replies.inbox");
        let owned = OutgoingName::from("replies.inbox".to_owned());
        let shared = OutgoingName::from(Str::from_static("replies.inbox"));

        assert_eq!(borrowed, owned);
        assert_eq!(owned, shared);
        assert_eq!(shared.as_str(), "replies.inbox");
        assert_eq!(borrowed.to_string(), "replies.inbox");
        assert_eq!(AsRef::<str>::as_ref(&owned), "replies.inbox");

        let mut names = HashSet::new();
        names.insert(borrowed);
        names.insert(owned);
        names.insert(shared);
        assert_eq!(names.len(), 1, "the form a name came in is not part of it");

        let from_cow = OutgoingName::from(Cow::Owned("orders.42".to_owned()));
        assert!(matches!(from_cow, OutgoingName::Owned(_)));
        assert!(matches!(
            OutgoingName::from(Cow::Borrowed("orders")),
            OutgoingName::Borrowed(_)
        ));
    }

    #[test]
    fn payload_mutates_in_place() {
        let mut out = Outgoing::new("t", BytesMut::from(&b"body"[..]));
        out.payload_mut().extend_from_slice(b"!");
        assert_eq!(out.payload(), b"body!");

        out.set_payload(b"fresh".as_slice());
        assert_eq!(out.payload(), b"fresh");
    }

    #[test]
    fn a_consumed_message_is_written_again_from_nothing() {
        let mut out = Outgoing::new("t", b"body".as_slice());
        out.consume();
        assert!(out.is_consumed());
        assert_eq!(out.payload(), b"");

        out.payload_mut().extend_from_slice(b"again");

        assert!(!out.is_consumed());
        assert_eq!(out.payload(), b"again");
    }

    #[test]
    fn the_payload_a_transport_keeps_is_copied_from_lent_bytes_and_empty_once_consumed() {
        let body = b"body".to_vec();
        let mut lent = <Lend as PayloadForm>::rebuilt("t".into(), &body, Headers::new());
        assert!(matches!(lent.payload, Payload::Lent(_)));
        assert_eq!(lent.take_payload(), b"body".as_slice());

        let mut consumed = Outgoing::new("t", b"body".as_slice());
        consumed.consume();
        assert!(consumed.take_payload().is_empty());
    }

    #[test]
    fn a_lent_payload_is_copied_where_something_writes_and_nowhere_else() {
        // What a publish stage rebuilding a message starts from: a transform that stamps a header
        // reads the payload and never copies it, and the copy happens at the first write.
        let body = b"body".to_vec();
        let mut out = <Lend as PayloadForm>::rebuilt("t".into(), &body, Headers::new());
        assert!(matches!(out.payload, Payload::Lent(_)));
        assert_eq!(out.payload(), b"body");

        out.payload_mut().extend_from_slice(b"!");
        assert!(matches!(out.payload, Payload::Owned(_)));
        assert_eq!(out.payload(), b"body!");
        assert_eq!(body, b"body", "the bytes it was lent are left as they were");

        out.set_payload(b"fresh".as_slice());
        assert_eq!(out.payload(), b"fresh");
    }
}
