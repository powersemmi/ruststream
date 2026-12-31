//! Per-delivery [`Context`], generic over the broker's typed per-delivery context `C` and the
//! application's typed shared state `S`.
//!
//! A `Context` is built for each delivery and threaded (as `&mut`) through the middleware chain
//! into the handler. It carries the channel the message arrived on, a working copy of the
//! headers (middleware may enrich them), the typed shared application state ([`Context::state`]),
//! and the broker's typed per-delivery context read by key ([`Context::context`] /
//! [`Context::set`]). Both steps are lazy: the delivery is asked for its header map the first time
//! anything reads it, and the map is borrowed until the first
//! [`headers_mut`](Context::headers_mut), so a delivery whose handler and middleware never touch
//! the headers pays neither the broker's accessor nor a clone.

#[cfg(ruststream_alloc)]
use alloc::boxed::Box;
#[cfg(ruststream_alloc)]
use alloc::vec::Vec;
use core::cell::OnceCell;
use core::fmt;
#[cfg(not(ruststream_alloc))]
use core::fmt::Write;
#[cfg(not(ruststream_alloc))]
use core::marker::PhantomData;
#[cfg(any(feature = "testing", not(ruststream_alloc)))]
use core::mem;

use ruststream_core::{EncodeBuf, Places};

#[cfg(feature = "testing")]
use crate::testing::coordinator::RecordedValue;
use crate::{Field, FieldMut, HeaderSet, Settle};

use super::dispatch::Delivery;
use super::failure::FailurePolicy;
use super::handler::{Continuation, ContinuationFuture, HandlerOutcome, HandlerResult, MaybeSend};
use crate::host::Halt;
#[cfg(feature = "tokio")]
use crate::main_runtime::MainRuntime;
#[cfg(not(ruststream_alloc))]
use crate::publish_failure::FailureSlot;
use crate::publish_failure::{ErrorHook, Failures, Reaction};
use ruststream_core::IfSend;
#[cfg(feature = "testing")]
use ruststream_core::MaybeSendSync;

#[cfg(not(ruststream_alloc))]
use crate::registrations::{Entry, REGISTRATIONS, Registrations, RegistrationsFull, Vacancy};

/// What a context reads the headers through: `Sync` where the core's `send` feature is on, because the
/// context then crosses threads; a bare reference without it.
type SourceRef<'a> = IfSend<&'a (dyn HeaderSource + Sync), &'a dyn HeaderSource>;

/// Where one delivery's header map comes from.
///
/// The map is a broker accessor, and answering it is work on most transports: a shadow buffer
/// over the record's header block, a parse, and the buffer's destruction. Most deliveries never
/// read the answer, so the context holds the source rather than the map and asks it at most once.
#[doc(hidden)]
pub trait HeaderSource {
    /// This delivery's headers as the broker reports them.
    fn headers(&self) -> &HeaderSet;
}

/// A map that is already built: the batch path, which carries no single delivery's headers, and
/// the tests that drive a context directly.
impl HeaderSource for HeaderSet {
    fn headers(&self) -> &HeaderSet {
        self
    }
}

/// A delivery's headers as a publish reads them: a map already in hand, or the source that
/// answers it, asked only when a transform reads it.
///
/// The broker's accessor is a parse and a buffer on most transports, so a reply whose transforms
/// read no header never reaches it.
#[derive(Clone, Copy)]
pub(crate) enum DeliveryHeaders<'a> {
    /// The map is already resolved: the handler read or modified it, or there is no delivery.
    Ready(&'a HeaderSet),
    /// Nothing has asked yet; the broker answers on the first read.
    Source(SourceRef<'a>),
}

impl<'a> DeliveryHeaders<'a> {
    /// The map, asking the source where nothing has yet.
    pub(crate) fn get(self) -> &'a HeaderSet {
        match self {
            Self::Ready(headers) => headers,
            Self::Source(source) => source.headers(),
        }
    }
}

impl<'a> From<&'a HeaderSet> for DeliveryHeaders<'a> {
    fn from(headers: &'a HeaderSet) -> Self {
        Self::Ready(headers)
    }
}

/// A map a delivery already answered: what the dispatch path hands the context of a delivery it
/// cannot share across threads.
impl HeaderSource for &HeaderSet {
    fn headers(&self) -> &HeaderSet {
        self
    }
}

/// The delivery itself, which is what the dispatch path hands the context.
#[doc(hidden)]
pub struct FromDelivery<'m, M>(pub(crate) &'m M);

impl<M> fmt::Debug for FromDelivery<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FromDelivery").finish_non_exhaustive()
    }
}

impl<M: Settle> HeaderSource for FromDelivery<'_, M> {
    fn headers(&self) -> &HeaderSet {
        self.0.headers()
    }
}

/// The settlement kind a post-settle hook is gated on. Drop and retry are distinct settlements
/// (`nack` without vs with requeue), so they gate separately: [`HandlerResult::drop`] gates on
/// [`Drop`](Self::Drop), [`HandlerResult::retry`] on [`Retry`](Self::Retry), and
/// [`HandlerResult::retry_after`] on [`RetryAfter`](Self::RetryAfter) regardless of the delay
/// value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutcomeKind {
    Ack,
    Drop,
    Retry,
    RetryAfter,
}

impl OutcomeKind {
    /// The settlement kind of `outcome`: the `requeue` flag splits a `Nack` into drop vs retry; the
    /// `NackAfter` delay value is discarded.
    fn of(outcome: HandlerResult) -> Self {
        match outcome {
            HandlerResult::Ack => Self::Ack,
            HandlerResult::Nack { requeue: false } => Self::Drop,
            HandlerResult::Nack { requeue: true } => Self::Retry,
            HandlerResult::NackAfter { .. } => Self::RetryAfter,
        }
    }
}

/// One registered post-settle hook: the future to run, the outcome variant it is gated on
/// (`None` means it runs regardless of how the message settled) and the `.error` registered
/// beside it. A hook with an `.error` runs its future after the publish the runtime makes for
/// the settlement; a hook with an `.error` and no future only reacts to a failed publish.
#[cfg(ruststream_alloc)]
struct AfterHook {
    gate: Option<OutcomeKind>,
    fut: Option<Continuation>,
    error: Option<ErrorHook>,
}

/// See the `alloc` form: without a heap the hooks are entries of a fixed table.
#[cfg(not(ruststream_alloc))]
type AfterHook = Entry<OutcomeKind, Continuation, ErrorHook>;

/// The registrations of one delivery: a list that grows with `alloc`, a fixed table without.
#[cfg(ruststream_alloc)]
type Hooks = Vec<AfterHook>;

/// See the `alloc` form.
#[cfg(not(ruststream_alloc))]
type Hooks = Registrations<OutcomeKind, Continuation, ErrorHook, REGISTRATIONS>;

/// The room of a fail-fast reason in a build without `alloc`.
#[cfg(not(ruststream_alloc))]
const FAIL_FAST_REASON_ROOM: usize = 128;

/// The continuations drained for one settlement.
#[cfg(ruststream_alloc)]
type Runnable = Vec<Continuation>;

/// See the `alloc` form.
#[cfg(not(ruststream_alloc))]
type Runnable = heapless::Vec<Continuation, REGISTRATIONS>;

/// What ties a context to the delivery and state types it was built for.
#[cfg(not(ruststream_alloc))]
type ContextMarker<'a, C, S> = PhantomData<fn(&'a ()) -> (C, S)>;

/// Per-delivery context, threaded through middleware and into the handler.
///
/// Carries the channel ([`name`](Self::name)), a working copy of the message
/// [`headers`](Self::headers) (middleware may enrich them for the handler; the broker message
/// itself is untouched), the typed shared application [state](Self::state) (where a publisher to
/// publish from a handler lives), and the broker's typed per-delivery context read by key
/// ([`context`](Self::context) / [`set`](Self::set)). The delivery's map is taken off the broker on
/// the first read of it, and the working copy is made on the first
/// [`headers_mut`](Self::headers_mut) call. Outgoing messages do not inherit it: replies and manual
/// publishes start from fresh headers, shaped by the publish pipeline.
///
/// # Examples
///
/// A handler reads its delivery through the context and takes extractors after it:
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
/// }
///
/// #[derive(Clone)]
/// struct Region(String);
///
/// #[derive(Clone, FromRef)]
/// struct AppState {
///     region: Region,
/// }
///
/// #[subscriber("orders", workers(4))]
/// async fn handle(
///     order: &Order,
///     ctx: &mut Context<'_, (), AppState>,
///     State(region): State<Region>,
/// ) -> HandlerOutcome {
///     if ctx.headers().get("x-dry-run").is_some() {
///         return HandlerOutcome::ack();
///     }
///     println!("order {} for {} on {}", order.id, region.0, ctx.name());
///     HandlerOutcome::ack()
/// }
/// # }
/// # fn main() {}
/// ```
pub struct Context<'a, C = (), S = ()> {
    name: &'a str,
    source: SourceRef<'a>,
    /// The delivery's own map, resolved off [`Context::source`] the first time anything reads it.
    original: OnceCell<&'a HeaderSet>,
    modified: Option<HeaderSet>,
    state: &'a S,
    cx: C,
    delivery: &'a Delivery<C>,
    after: Hooks,
    /// Where a publish the runtime makes for this delivery leaves its failure for the `.error`
    /// closure to read; the worker awaits [`FailureSlot::react`] after the settle.
    #[cfg(not(ruststream_alloc))]
    failures: FailureSlot,
    failfast: Option<&'a dyn Halt>,
    /// The dispatch loop's encode buffer, lent to this delivery's reply. `None` where the
    /// context was built without one, and then the reply encodes into a buffer of its own.
    encode: Option<&'a mut EncodeBuf>,
    /// The subscription's places, lent to this delivery: a reply or a copy the runtime publishes
    /// for it and that is refused keeps its message there, without `alloc`. With `alloc` it holds
    /// nothing.
    places: Places<'a>,
    /// The subscriber's materialization policy, set by the dispatcher from the definition's
    /// failure policies. It reaches the handler body because a `Headers` contract is parsed
    /// there rather than in the decode adapter.
    decode: FailurePolicy,
    /// Set by the [`Typed`](super::typed::Typed) decode adapter when the payload fails to decode,
    /// so the dispatcher can record the outcome as a decode failure (otherwise indistinguishable
    /// from a handler drop). Present under the `testing` feature (harness classification) and the
    /// `otel` feature (the consume layer's decode-failure counter).
    #[cfg(any(feature = "testing", feature = "otel"))]
    decode_failed: bool,
    /// The value the delivery lent the handler on the carried lane, cloned for the harness's
    /// record; `None` everywhere else, and always outside a harness run.
    #[cfg(feature = "testing")]
    carried: Option<RecordedValue>,
}

impl<C, S> fmt::Debug for Context<'_, C, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("name", &self.name)
            .field("after_hooks", &self.after.len())
            .finish_non_exhaustive()
    }
}

impl<'a, C, S> Context<'a, C, S> {
    /// Creates a context for one delivery, taking the headers off `source` when something first
    /// asks for them and carrying the typed per-delivery context `cx` (built by
    /// [`BuildContext`](crate::BuildContext) from the broker message).
    pub(crate) fn new(
        name: &'a str,
        source: SourceRef<'a>,
        state: &'a S,
        cx: C,
        delivery: &'a Delivery<C>,
    ) -> Self {
        Self {
            name,
            source,
            original: OnceCell::new(),
            modified: None,
            state,
            cx,
            delivery,
            after: Hooks::new(),
            #[cfg(not(ruststream_alloc))]
            failures: FailureSlot::new(),
            failfast: None,
            encode: None,
            places: Places::none(),
            decode: FailurePolicy::Drop,
            #[cfg(any(feature = "testing", feature = "otel"))]
            decode_failed: false,
            #[cfg(feature = "testing")]
            carried: None,
        }
    }

    /// Records that the payload failed to decode for this delivery. Called by the decode adapter so
    /// the harness and the otel consume layer can classify the outcome as a decode failure.
    #[cfg(any(feature = "testing", feature = "otel"))]
    pub(crate) fn mark_decode_failed(&mut self) {
        self.decode_failed = true;
    }

    /// Reads the decode-failure flag without clearing it. The otel consume layer runs inside the
    /// dispatch (before the harness's clearing [`took_decode_failed`](Self::took_decode_failed)
    /// read), so its read must leave the flag in place.
    #[cfg(feature = "otel")]
    #[doc(hidden)]
    pub fn decode_failed(&self) -> bool {
        self.decode_failed
    }

    /// Returns and clears the decode-failure flag for this delivery.
    #[cfg(feature = "testing")]
    pub(crate) fn took_decode_failed(&mut self) -> bool {
        mem::take(&mut self.decode_failed)
    }

    /// Keeps a clone of the value the delivery lent the handler, for the harness to record: the
    /// carried value never was bytes, so the payload the record keeps cannot stand for it.
    /// Nothing is cloned outside a harness run.
    #[cfg(feature = "testing")]
    pub(crate) fn record_carried<T: Clone + MaybeSendSync + 'static>(&mut self, value: &T) {
        if self.delivery.hooks.coordinator().is_some() {
            self.carried = Some(RecordedValue::of(value));
        }
    }

    /// Takes the value [`record_carried`](Self::record_carried) kept for this delivery.
    #[cfg(feature = "testing")]
    pub(crate) fn take_carried(&mut self) -> Option<RecordedValue> {
        self.carried.take()
    }

    /// Attaches the runtime's error-shutdown handle, so a fail-fast decode policy can tear the
    /// service down from inside the handler. The dispatch loop sets this; contexts built in tests
    /// leave it unset (a fail-fast there logs but cannot reach the run loop).
    #[must_use]
    pub(crate) fn with_failfast(mut self, failfast: &'a dyn Halt) -> Self {
        self.failfast = Some(failfast);
        self
    }

    /// Lends this delivery the dispatch loop's encode buffer.
    ///
    /// One buffer per sequential loop, per keyed worker and per pooled worker task, so a reply
    /// encoded into it allocates only while it is growing - which it stops doing after the
    /// subscription's first message. What the buffer is worth to the publish depends on the
    /// broker: a publisher that reads the payload is lent it, and one that keeps the payload is
    /// handed a buffer of its own regardless.
    pub(crate) fn with_encode_buffer(mut self, buf: &'a mut EncodeBuf) -> Self {
        self.encode = Some(buf);
        self
    }

    /// Lends this delivery the subscription's places, which a refused reply or copy keeps its
    /// message in.
    pub(crate) const fn with_refusal_places(mut self, places: Places<'a>) -> Self {
        self.places = places;
        self
    }

    /// The subscription's places this delivery was lent: where a refused reply or copy keeps its
    /// message.
    pub(crate) const fn refusal_places(&self) -> Places<'a> {
        self.places
    }

    /// Takes the loop's encode buffer out for this delivery's reply.
    ///
    /// Taken rather than borrowed, so the rest of the context stays readable while the reply is
    /// being built: what the publish needs of the context (the subscription's name, the
    /// delivery's headers) is read next to the buffer, not through it.
    pub(crate) fn take_encode_buffer(&mut self) -> Option<&'a mut EncodeBuf> {
        self.encode.take()
    }

    /// Attaches the subscriber's effective materialization policy, so a handler-side contract
    /// (a [`Headers`](super::Headers) parameter) settles by the same policy as the
    /// payload codec no matter where the policy was named - in the attribute, or on the builder
    /// at the mount site.
    pub(crate) fn with_decode_policy(mut self, decode: FailurePolicy) -> Self {
        self.decode = decode;
        self
    }

    /// The materialization policy in force for this delivery: what happens to a payload that
    /// does not decode, or a header contract that does not parse.
    ///
    /// The `#[subscriber]` expansion reads it to settle a failed
    /// [`Headers`](super::Headers) extraction; a hand-written handler can read it for the
    /// same reason.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::str;
    ///
    /// use ruststream::IncomingMessage;
    /// use ruststream::runtime::{Context, FailurePolicy, HandlerOutcome};
    ///
    /// /// A hand-written handler reads the payload as text itself, and settles one that is not the
    /// /// way the registration's decode policy says.
    /// async fn handle<M: IncomingMessage>(msg: &M, ctx: &mut Context<'_>) -> HandlerOutcome {
    ///     let Ok(line) = str::from_utf8(msg.payload()) else {
    ///         return match ctx.decode_policy() {
    ///             FailurePolicy::Retry => HandlerOutcome::retry(),
    ///             FailurePolicy::RetryAfter(delay) => HandlerOutcome::retry_after(delay),
    ///             FailurePolicy::Skip => HandlerOutcome::ack(),
    ///             _ => HandlerOutcome::drop(),
    ///         };
    ///     };
    ///     tracing::info!(line, "handled");
    ///     HandlerOutcome::ack()
    /// }
    /// ```
    #[must_use]
    pub fn decode_policy(&self) -> FailurePolicy {
        self.decode
    }

    /// Triggers a fail-fast shutdown for `reason` if a handle is attached, naming this delivery's
    /// subscription. Used by the decode path when its policy is
    /// [`FailFast`](super::FailurePolicy::FailFast).
    pub(crate) fn fail_fast(&self, reason: &str) {
        if let Some(failfast) = self.failfast {
            failfast.fail(self.name, reason);
        }
    }

    /// [`fail_fast`](Self::fail_fast) with the reason `what: cause`. Without `alloc` the reason is
    /// formatted into a fixed room and a reason past it is cut to `what`, so a fail-fast still
    /// shuts down with the subscription's name.
    pub(crate) fn fail_fast_with(&self, what: &str, cause: impl fmt::Display) {
        if self.failfast.is_none() {
            return;
        }
        #[cfg(ruststream_alloc)]
        self.fail_fast(&alloc::format!("{what}: {cause}"));
        #[cfg(not(ruststream_alloc))]
        {
            let mut reason = heapless::String::<FAIL_FAST_REASON_ROOM>::new();
            if write!(reason, "{what}: {cause}").is_err() {
                reason.clear();
                let _ = reason.push_str(what);
            }
            self.fail_fast(&reason);
        }
    }

    /// The channel (name / subject) the message arrived on.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name
    }

    /// The runtime the app runs on: the one explicit way from a handler on dedicated threads
    /// (`threads(n)`) to send work to the app's runtime (see [`MainRuntime`]). On any other
    /// placement the handler already runs there.
    ///
    /// # Panics
    ///
    /// Panics where the subscription opened outside the context of a Tokio runtime, as Tokio's
    /// `Handle::current` does there; a subscription the Tokio runner starts always opens inside
    /// one.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::IncomingMessage;
    /// use ruststream::runtime::{Context, HandlerOutcome};
    ///
    /// async fn notify(_id: u64) {}
    ///
    /// async fn handle<M: IncomingMessage>(_msg: &M, ctx: &mut Context<'_>) -> HandlerOutcome {
    ///     // The notification leaves the handler's thread; the handler does not wait for it.
    ///     ctx.main_runtime().spawn(notify(7));
    ///     HandlerOutcome::ack()
    /// }
    /// ```
    #[cfg(feature = "tokio")]
    #[must_use]
    pub fn main_runtime(&self) -> &MainRuntime {
        self.delivery
            .runtime
            .as_ref()
            .expect("the subscription opened outside the context of a Tokio runtime")
    }

    /// The delivery's own headers, taken off the broker on the first call and kept for the rest
    /// of the delivery.
    fn original(&self) -> &'a HeaderSet {
        self.original.get_or_init(|| self.source.headers())
    }

    /// The working copy of the message headers.
    #[must_use]
    pub fn headers(&self) -> &HeaderSet {
        self.modified
            .as_ref()
            .map_or_else(|| self.original(), |modified| modified)
    }

    /// The headers a publish made from inside this delivery reads, without asking the broker
    /// for them until a transform does.
    pub(crate) fn delivery_headers(&self) -> DeliveryHeaders<'_> {
        if let Some(modified) = &self.modified {
            return DeliveryHeaders::Ready(modified);
        }
        self.original
            .get()
            .map_or(DeliveryHeaders::Source(self.source), |original| {
                DeliveryHeaders::Ready(original)
            })
    }

    /// The working copy of the message headers, mutably. The first call clones the message
    /// headers; later calls return the same copy.
    pub fn headers_mut(&mut self) -> &mut HeaderSet {
        let original = self.original();
        self.modified.get_or_insert_with(|| original.clone())
    }

    /// Returns the shared application state: the typed `S` the app's `on_startup` produced (or
    /// `()` when the app declares none), borrowed for the delivery. Read its fields directly.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// /// What `on_startup` produced, shared by every delivery.
    /// struct Config {
    ///     region: String,
    /// }
    ///
    /// #[subscriber("orders")]
    /// async fn handle(order: &Order, ctx: &mut Context<'_, (), Config>) -> HandlerOutcome {
    ///     tracing::info!(order.id, region = ctx.state().region, "accepted");
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[must_use]
    pub fn state(&self) -> &S {
        self.state
    }

    /// Reads a broker-supplied per-delivery field off the typed context by compile-time `key`.
    ///
    /// The key is a zero-sized selector the broker exports; resolution is a direct field read off
    /// the typed context (no hashing, boxing, or downcasting). The default `()` context carries no
    /// fields, so keys exist only for brokers that expose a context type. For shared app state use
    /// [`state`](Self::state) instead.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::runtime::{Context, HandlerOutcome};
    /// use ruststream::{Field, IncomingMessage};
    ///
    /// /// A broker's per-delivery context with one field, and the key that reads it.
    /// struct Delivery {
    ///     offset: u64,
    /// }
    ///
    /// #[derive(Clone, Copy)]
    /// struct Offset;
    ///
    /// impl Field<Delivery> for Offset {
    ///     type Value<'a> = u64;
    ///     fn get(self, d: &Delivery) -> u64 {
    ///         d.offset
    ///     }
    /// }
    ///
    /// async fn handle<M: IncomingMessage>(
    ///     _msg: &M,
    ///     ctx: &mut Context<'_, Delivery>,
    /// ) -> HandlerOutcome {
    ///     tracing::info!(offset = ctx.context(Offset), "handled");
    ///     HandlerOutcome::ack()
    /// }
    /// ```
    pub fn context<K: Field<C>>(&self, key: K) -> K::Value<'_> {
        key.get(&self.cx)
    }

    /// The broker's per-delivery context, borrowed for the publish path.
    ///
    /// A reply published from this handler carries the delivery's typed context to its static
    /// [`PublishTransform`](super::PublishTransform) as a [`PublishContext`](super::PublishContext); this is
    /// the accessor the runtime uses to build that read-only view.
    pub(crate) fn cx_ref(&self) -> &C {
        &self.cx
    }

    /// Writes a per-delivery scratch value downstream handlers read by `key`.
    ///
    /// Middleware uses this to hand typed data to downstream handlers (an authenticated user, a
    /// correlation id) without serializing it into the headers, when the context type exposes a
    /// writable ([`FieldMut`](crate::FieldMut)) key.
    ///
    /// # Examples
    ///
    /// ```
    /// use ruststream::runtime::{Context, Handler, HandlerOutcome, Layer};
    /// use ruststream::{Field, FieldMut};
    /// # use ruststream::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order {
    /// #     id: u64,
    /// # }
    ///
    /// /// A broker's per-delivery context, with a slot for the authenticated user.
    /// #[derive(Default)]
    /// struct Scratch {
    ///     user: Option<u64>,
    /// }
    ///
    /// #[derive(Clone, Copy)]
    /// struct User;
    ///
    /// impl Field<Scratch> for User {
    ///     type Value<'a> = Option<&'a u64>;
    ///     fn get(self, s: &Scratch) -> Option<&u64> {
    ///         s.user.as_ref()
    ///     }
    /// }
    ///
    /// impl FieldMut<Scratch> for User {
    ///     type Owned = u64;
    ///     fn set(self, s: &mut Scratch, value: u64) {
    ///         s.user = Some(value);
    ///     }
    /// }
    ///
    /// # /// The identity provider's check: the user a valid token was issued to.
    /// # fn verify_token(_token: &str) -> Option<u64> {
    /// #     None
    /// # }
    /// /// Verifies the delivery's bearer token and records whose it is before the handler runs.
    /// struct Authenticate;
    ///
    /// struct Authenticated<H>(H);
    ///
    /// impl<H> Layer<H> for Authenticate {
    ///     type Handler = Authenticated<H>;
    ///
    ///     fn layer(&self, inner: H) -> Authenticated<H> {
    ///         Authenticated(inner)
    ///     }
    /// }
    ///
    /// impl<M, S, H> Handler<M, Scratch, S> for Authenticated<H>
    /// where
    ///     M: Send + Sync,
    ///     S: Send + Sync,
    ///     H: Handler<M, Scratch, S>,
    /// {
    ///     async fn handle(&self, msg: &M, ctx: &mut Context<'_, Scratch, S>) -> HandlerOutcome {
    ///         let Some(user) = ctx
    ///             .headers()
    ///             .get_str("authorization")
    ///             .and_then(|value| value.strip_prefix("Bearer "))
    ///             .and_then(verify_token)
    ///         else {
    ///             return HandlerOutcome::drop();
    ///         };
    ///         ctx.set(User, user);
    ///         self.0.handle(msg, ctx).await
    ///     }
    /// }
    ///
    /// /// Reads the user the layer recorded.
    /// #[subscriber("orders")]
    /// async fn accept(order: &Order, ctx: &mut Context<'_, Scratch>) -> HandlerOutcome {
    ///     let Some(user) = ctx.context(User) else {
    ///         return HandlerOutcome::drop();
    ///     };
    ///     println!("user {user} placed order {}", order.id);
    ///     HandlerOutcome::ack()
    /// }
    /// ```
    pub fn set<K: FieldMut<C>>(&mut self, key: K, value: K::Owned) {
        key.set(&mut self.cx, value);
    }

    /// Begins registering a post-settle hook gated on `outcome`.
    ///
    /// The returned builder's [`then`](After::then) registers a future that the dispatcher runs
    /// once the message has been settled, but only if the actual settlement matches `outcome` by
    /// kind. The four kinds are distinct: [`HandlerOutcome::ack`], [`HandlerOutcome::drop`] (nack
    /// without requeue), [`HandlerOutcome::retry`] (nack with requeue), and
    /// [`HandlerOutcome::retry_after`] (which matches regardless of the delay). So a hook gated
    /// on `drop()` does not fire on a `retry()` settlement, and vice versa. Multiple hooks
    /// accumulate and every matching one runs. Any continuation already attached to the gate
    /// value itself is ignored: the hook future is what `then` registers.
    ///
    /// The hook is scoped to the whole delivery. On the batch path a `Context` is one per batch,
    /// so a hook registered here runs after the entire batch settles; because a batch has
    /// per-element outcomes, the outcome gate is ignored there and only [`after_settle`](Self::after_settle)
    /// hooks (which run regardless) fire (see that method).
    ///
    /// The hook's future is `Send` with the Tokio runner on, and carries no `Send` on the embedded
    /// runtime alone: see [`then`](After::then).
    ///
    /// # Cancel safety
    ///
    /// Post-settle hooks are at-most-once: the message is already settled before any hook runs, so
    /// a hook that panics, or that is lost when the process crashes, never causes a redelivery and
    /// never blocks the next delivery. A graceful shutdown drains in-flight hooks (bounded by the
    /// app's [`shutdown_timeout`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.RustStream.html#method.shutdown_timeout)); an aborted shutdown may
    /// drop them.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// async fn notify_shipping(_id: u64) {}
    ///
    /// #[subscriber("orders")]
    /// async fn accept(order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    ///     let id = order.id;
    ///     // Shipping hears of the order only once it is acked, never for one that comes back.
    ///     ctx.after(HandlerOutcome::ack())
    ///         .then(async move { notify_shipping(id).await });
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    // The gate is a just-built outcome token (`after(HandlerOutcome::ack())`); a reference
    // parameter would force `&` noise at every call site.
    #[cfg(ruststream_alloc)]
    #[allow(clippy::needless_pass_by_value)]
    pub fn after(&mut self, outcome: HandlerOutcome) -> After<'_, 'a, C, S> {
        After {
            ctx: self,
            gate: Some(OutcomeKind::of(outcome.outcome())),
        }
    }

    /// Registers a post-settle hook gated on the outcome kind of `outcome`; the builder takes the
    /// hook's continuation. A delivery holds a fixed number of registrations, and the call is
    /// refused with [`RegistrationsFull`] once they are taken; nothing registered is dropped.
    ///
    /// # Errors
    ///
    /// [`RegistrationsFull`] when the delivery already holds all its registrations.
    #[cfg(not(ruststream_alloc))]
    #[allow(clippy::needless_pass_by_value)] // see the `alloc` form
    pub fn after(
        &mut self,
        outcome: HandlerOutcome,
    ) -> Result<After<'_, 'a, C, S>, RegistrationsFull> {
        Ok(After {
            vacancy: self.after.vacancy()?,
            gate: Some(OutcomeKind::of(outcome.outcome())),
            context: PhantomData,
        })
    }

    /// Registers a post-settle hook that runs only after the message is acked.
    ///
    /// Sugar for `self.after(HandlerOutcome::ack()).then(fut)`; see [`after`](Self::after) for
    /// the gating and cancel-safety semantics.
    ///
    /// # Cancel safety
    ///
    /// At-most-once, as for [`after`](Self::after): the ack has already happened, so a lost hook
    /// never redelivers.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// async fn warm_cache(_id: u64) {}
    ///
    /// #[subscriber("orders")]
    /// async fn accept(order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    ///     let id = order.id;
    ///     ctx.after_ack(async move { warm_cache(id).await });
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(ruststream_alloc)]
    pub fn after_ack(&mut self, fut: impl ContinuationFuture) {
        self.after.push(AfterHook {
            gate: Some(OutcomeKind::Ack),
            fut: Some(Box::pin(fut)),
            error: None,
        });
    }

    /// Registers a post-settle hook that runs only after the message is acked: sugar for
    /// `self.after(HandlerOutcome::ack())?.then(fut)`. The continuation must fit its room.
    ///
    /// # Errors
    ///
    /// [`RegistrationsFull`] when the delivery already holds all its registrations.
    #[cfg(not(ruststream_alloc))]
    pub fn after_ack(&mut self, fut: impl ContinuationFuture) -> Result<(), RegistrationsFull> {
        self.after.vacancy()?.put(AfterHook {
            gate: Some(OutcomeKind::Ack),
            fut: Some(Continuation::new(fut)),
            error: None,
        });
        Ok(())
    }

    /// Registers a post-settle hook that runs after the message settles, whatever the outcome.
    ///
    /// Unlike [`after`](Self::after) this has no outcome gate, so it fires on `Ack`, `Drop`,
    /// `Retry`, and `RetryAfter` alike. It is the only post-settle form honoured on the batch path, where the
    /// per-element outcomes make an outcome gate ill-defined; there it runs once after the whole
    /// batch has been settled.
    ///
    /// # Cancel safety
    ///
    /// At-most-once, as for [`after`](Self::after).
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use std::time::Instant;
    ///
    /// use ruststream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders")]
    /// async fn accept(order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    ///     let started = Instant::now();
    ///     // Recorded whatever the outcome: an ack, a drop or a retry.
    ///     ctx.after_settle(async move {
    ///         tracing::info!(elapsed = ?started.elapsed(), "settled");
    ///     });
    ///     if order.id == 0 {
    ///         return HandlerOutcome::drop();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(ruststream_alloc)]
    pub fn after_settle(&mut self, fut: impl ContinuationFuture) {
        self.after.push(AfterHook {
            gate: None,
            fut: Some(Box::pin(fut)),
            error: None,
        });
    }

    /// Registers a post-settle hook that runs after the message settles, whatever the outcome.
    /// The continuation must fit its room.
    ///
    /// # Errors
    ///
    /// [`RegistrationsFull`] when the delivery already holds all its registrations.
    #[cfg(not(ruststream_alloc))]
    pub fn after_settle(&mut self, fut: impl ContinuationFuture) -> Result<(), RegistrationsFull> {
        self.after.vacancy()?.put(AfterHook {
            gate: None,
            fut: Some(Continuation::new(fut)),
            error: None,
        });
        Ok(())
    }

    /// The buffer a failed publish of this delivery leaves its failure in.
    #[cfg(not(ruststream_alloc))]
    pub(crate) const fn failure_slot(&mut self) -> &mut FailureSlot {
        &mut self.failures
    }

    /// Whether a failed publish left its failure, and the `.error` waiting on it, in the buffer.
    #[cfg(not(ruststream_alloc))]
    pub(crate) const fn has_failures(&self) -> bool {
        self.failures.is_pending()
    }

    /// The buffer a failed publish left its failure in, taken out so it outlives the context: the
    /// worker runs the `.error` closure on it after the delivery is settled, and the context goes
    /// before that. `None` when nothing failed, which costs the check alone.
    #[cfg(not(ruststream_alloc))]
    pub(crate) fn take_failures(&mut self) -> Option<FailureSlot> {
        self.failures
            .is_pending()
            .then(|| mem::take(&mut self.failures))
    }

    /// Whether this delivery registered any post-settle hook at all. The dispatch path reads it
    /// first so a delivery that registered none never builds the drained list.
    pub(crate) fn has_hooks(&self) -> bool {
        !self.after.is_empty()
    }

    /// Drains the registered hooks whose gate matches `outcome` (and the ungated ones), in
    /// registration order. Used by the single-message dispatch path after it settles the message.
    #[cfg(not(ruststream_alloc))]
    pub(crate) fn take_hooks_for(&mut self, outcome: HandlerResult) -> Runnable {
        self.after.take_for(OutcomeKind::of(outcome))
    }

    /// See the form for `alloc`.
    #[cfg(ruststream_alloc)]
    pub(crate) fn take_hooks_for(&mut self, outcome: HandlerResult) -> Runnable {
        let kind = OutcomeKind::of(outcome);
        let mut runnable = Vec::new();
        let mut kept = Vec::new();
        for hook in self.after.drain(..) {
            if hook.gate.is_none_or(|gate| gate == kind) {
                runnable.extend(hook.fut);
            } else {
                kept.push(hook);
            }
        }
        self.after = kept;
        runnable
    }

    /// Drains the ungated hooks (registered via [`after_settle`](Self::after_settle)), in
    /// registration order. Used by the batch dispatch path, where per-element outcomes make the
    /// outcome gate ill-defined, so only ungated hooks run.
    #[cfg(not(ruststream_alloc))]
    pub(crate) fn take_settle_hooks(&mut self) -> Runnable {
        self.after.take_ungated()
    }

    /// See the form for `alloc`.
    #[cfg(ruststream_alloc)]
    pub(crate) fn take_settle_hooks(&mut self) -> Runnable {
        let mut runnable = Vec::new();
        let mut kept = Vec::new();
        for hook in self.after.drain(..) {
            if hook.gate.is_none() {
                runnable.extend(hook.fut);
            } else {
                kept.push(hook);
            }
        }
        self.after = kept;
        runnable
    }

    /// Takes the reaction registered for a delivery that settles by `outcome`: the first
    /// `.error` registered under that kind with the `.then` beside it. Every other registration
    /// of the kind keeps its `.then` as a plain post-settle hook, and its `.error` is dropped. A
    /// delivery that registered no hook pays the emptiness check alone.
    #[inline]
    pub(crate) fn take_reaction_for(&mut self, outcome: HandlerResult) -> Option<Reaction> {
        if self.after.is_empty() {
            return None;
        }
        self.reaction_registered_for(outcome)
    }

    /// The registered case of [`take_reaction_for`](Self::take_reaction_for), off the path of a
    /// delivery that registered nothing.
    #[cfg(not(ruststream_alloc))]
    #[cold]
    #[inline(never)]
    fn reaction_registered_for(&mut self, outcome: HandlerResult) -> Option<Reaction> {
        self.after
            .take_reaction(OutcomeKind::of(outcome))
            .map(|(error, then)| Reaction::new(error, then))
    }

    /// See the form for `alloc`.
    #[cfg(ruststream_alloc)]
    #[cold]
    #[inline(never)]
    fn reaction_registered_for(&mut self, outcome: HandlerResult) -> Option<Reaction> {
        let kind = OutcomeKind::of(outcome);
        let mut chosen = None;
        let mut at = 0;
        while at < self.after.len() {
            let hook = &mut self.after[at];
            let Some(error) = hook.error.take() else {
                at += 1;
                continue;
            };
            if chosen.is_none() && hook.gate == Some(kind) {
                chosen = Some(Reaction::new(error, hook.fut.take()));
                self.after.remove(at);
            } else if hook.fut.is_none() {
                self.after.remove(at);
            } else {
                at += 1;
            }
        }
        chosen
    }

    /// Keeps the `.then` of every registered `.error` as a plain post-settle hook and drops the
    /// errors: the outcome the handler returned carries an `.error` of its own, which wins.
    #[inline]
    pub(crate) fn demote_errors(&mut self) {
        if self.after.is_empty() {
            return;
        }
        #[cfg(ruststream_alloc)]
        self.after.retain_mut(|hook| {
            hook.error = None;
            hook.fut.is_some()
        });
        #[cfg(not(ruststream_alloc))]
        self.after.demote_errors();
    }

    /// Returns the subscription's delivery context: the task tracker post-settle
    /// [`HandlerResult::and_after`] continuations are spawned onto, and the publisher and address
    /// the `retry_after` fallback re-publishes through.
    ///
    /// Borrowed for the scope's lifetime rather than the context's, so the batch path can settle
    /// through it after handing `&mut self` to the handler - and so no borrow of the context is
    /// held across an await, which would demand `Context: Sync`.
    pub(crate) fn delivery(&self) -> &'a Delivery<C> {
        self.delivery
    }

    /// The subscription's name, borrowed for the scope's lifetime rather than the context's.
    ///
    /// [`name`](Self::name) borrows through `&self`, so a batch path that hands `&mut self` to
    /// the handler and still has to name the subscription afterwards had to copy the name into a
    /// `String` once per batch. The name outlives every delivery of the subscription, so the
    /// longer borrow is what it always was.
    pub(crate) fn subscription(&self) -> &'a str {
        self.name
    }
}

/// A builder for an outcome-gated post-settle hook, returned by [`Context::after`].
///
/// Call [`then`](Self::then) to register the continuation. Holding it without calling `then`
/// registers nothing.
#[must_use = "call `.then(fut)` to register the post-settle hook"]
pub struct After<'ctx, 'a, C = (), S = ()> {
    #[cfg(ruststream_alloc)]
    ctx: &'ctx mut Context<'a, C, S>,
    /// The room `Context::after` found, so registering cannot fail.
    #[cfg(not(ruststream_alloc))]
    vacancy: Vacancy<'ctx, OutcomeKind, Continuation, ErrorHook, REGISTRATIONS>,
    gate: Option<OutcomeKind>,
    #[cfg(not(ruststream_alloc))]
    context: ContextMarker<'a, C, S>,
}

impl<C, S> fmt::Debug for After<'_, '_, C, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("After").field("gate", &self.gate).finish()
    }
}

impl<'ctx, 'a, C, S> After<'ctx, 'a, C, S> {
    /// Registers `fut` to run after the message settles, if the settlement matches the gate this
    /// builder was created with (see [`Context::after`]).
    ///
    /// The future is `Send` with the Tokio runner on. On the embedded runtime alone it carries no
    /// `Send`, so it may hold the local bus's publisher or an `Rc`.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// async fn alert(_id: u64) {}
    ///
    /// #[subscriber("orders")]
    /// async fn accept(order: &Order, ctx: &mut Context<'_>) -> HandlerOutcome {
    ///     let id = order.id;
    ///     // Someone hears of an order that was dropped for good, and only of that one.
    ///     ctx.after(HandlerOutcome::drop())
    ///         .then(async move { alert(id).await });
    ///     if id == 0 {
    ///         return HandlerOutcome::drop();
    ///     }
    ///     HandlerOutcome::ack()
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn then(self, fut: impl ContinuationFuture) -> AfterThen<'ctx, 'a, C, S> {
        #[cfg(ruststream_alloc)]
        {
            let at = self.ctx.after.len();
            self.ctx.after.push(AfterHook {
                gate: self.gate,
                fut: Some(Box::pin(fut)),
                error: None,
            });
            AfterThen { ctx: self.ctx, at }
        }
        #[cfg(not(ruststream_alloc))]
        {
            let entry = self.vacancy.put_mut(AfterHook {
                gate: self.gate,
                fut: Some(Continuation::new(fut)),
                error: None,
            });
            AfterThen {
                entry,
                context: PhantomData,
            }
        }
    }

    /// Registers `react` to run if a publish the runtime makes for this delivery fails while it
    /// settles by the outcome this builder was created with: the reply of `out_reply`, the
    /// delayed retry copy, or the dead-letter copy.
    ///
    /// It is [`HandlerOutcome::error`] for a handler that returns no outcome of its own, or whose
    /// reply has none to carry it. The continuation receives the
    /// [`Failures`], one [`Failed`](crate::Failed) holding the error and the message that did not
    /// go out, runs after the delivery is settled, and the
    /// handler never runs again because of the failure. The first one registered for the kind
    /// wins; an outcome that carries its own `.error` takes precedence over it. Without any, the
    /// failure is logged with the subscription, the destination, the message type and the error,
    /// and the publish is not repeated: the message is lost unless the broker took it.
    ///
    /// A [`then`](AfterError::then) chained after it becomes the success half: it runs once the
    /// publish succeeded, and never when it failed, where `.error` runs on a failure only.
    ///
    /// The closure and its future are `Send` with the Tokio runner on; on the embedded runtime
    /// alone they carry no `Send`.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct QuoteRequest {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "quotes")]
    /// struct Quote {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("prices", reply)]
    /// async fn quote(req: &QuoteRequest, ctx: &mut Context<'_>) -> Quote {
    ///     let id = req.id;
    ///     // The reply is published after the ack; if that fails, the log says which quote.
    ///     ctx.after(HandlerOutcome::ack())
    ///         .error(async move |failures: Failures| {
    ///             for failed in failures {
    ///                 tracing::warn!(id, error = %failed.error(), "the quote was not sent");
    ///             }
    ///         });
    ///     Quote { id }
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(ruststream_alloc)]
    pub fn error<React, Reaction>(self, react: React) -> AfterError<'ctx, 'a, C, S>
    where
        React: FnOnce(Failures) -> Reaction + MaybeSend + 'static,
        Reaction: ContinuationFuture,
    {
        self.register_error(ErrorHook::new(react))
    }

    /// Registers `react` to run if a publish the runtime makes for this delivery fails, as the
    /// build with `alloc` does, with the failures borrowed from the worker's fixed buffer: the
    /// closure is `async move |failures: &Failures| { .. }`, its captures take at most 128 bytes
    /// and the future it returns at most 256.
    #[cfg(not(ruststream_alloc))]
    pub fn error<React>(self, react: React) -> AfterError<'ctx, 'a, C, S>
    where
        React: for<'failures> AsyncFnOnce(&'failures Failures) + MaybeSend + 'static,
    {
        self.register_error(ErrorHook::new(react))
    }

    fn register_error(self, hook: ErrorHook) -> AfterError<'ctx, 'a, C, S> {
        // The builder is always made by `Context::after`, which gates it on an outcome kind.
        let gate = self.gate.unwrap_or(OutcomeKind::Ack);
        #[cfg(ruststream_alloc)]
        {
            let at = self.ctx.after.len();
            self.ctx.after.push(AfterHook {
                gate: Some(gate),
                fut: None,
                error: Some(hook),
            });
            AfterError { ctx: self.ctx, at }
        }
        #[cfg(not(ruststream_alloc))]
        {
            let entry = self.vacancy.put_mut(AfterHook {
                gate: Some(gate),
                fut: None,
                error: Some(hook),
            });
            AfterError {
                entry,
                context: PhantomData,
            }
        }
    }
}

/// What [`After::then`] returns: the registered post-settle hook, which [`error`](Self::error)
/// can still tie to the outcome of the runtime's publish.
#[derive(Debug)]
pub struct AfterThen<'ctx, 'a, C = (), S = ()> {
    #[cfg(ruststream_alloc)]
    ctx: &'ctx mut Context<'a, C, S>,
    #[cfg(ruststream_alloc)]
    at: usize,
    #[cfg(not(ruststream_alloc))]
    entry: &'ctx mut AfterHook,
    #[cfg(not(ruststream_alloc))]
    context: ContextMarker<'a, C, S>,
}

impl<C, S> AfterThen<'_, '_, C, S> {
    /// Registers `react` to run if a publish the runtime makes for this delivery fails, as
    /// [`After::error`] does, and makes the `.then` just registered its success half: it runs
    /// once the publish succeeded and never when it failed. Where the runtime makes no publish
    /// for the delivery, the `.then` runs once the delivery is settled.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct QuoteRequest {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "quotes")]
    /// struct Quote {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("prices", reply)]
    /// async fn quote(req: &QuoteRequest, ctx: &mut Context<'_>) -> Quote {
    ///     let id = req.id;
    ///     ctx.after(HandlerOutcome::ack())
    ///         .then(async move { tracing::info!(id, "the quote was sent") })
    ///         .error(async move |failures: Failures| {
    ///             for failed in failures {
    ///                 tracing::warn!(id, error = %failed.error(), "the quote was not sent");
    ///             }
    ///         });
    ///     Quote { id }
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[cfg(ruststream_alloc)]
    pub fn error<React, Reaction>(self, react: React)
    where
        React: FnOnce(Failures) -> Reaction + MaybeSend + 'static,
        Reaction: ContinuationFuture,
    {
        self.register_error(ErrorHook::new(react));
    }

    /// Registers `react` as [`After::error`] does and makes the `.then` just registered its
    /// success half, with the failures borrowed from the worker's fixed buffer.
    #[cfg(not(ruststream_alloc))]
    pub fn error<React>(self, react: React)
    where
        React: for<'failures> AsyncFnOnce(&'failures Failures) + MaybeSend + 'static,
    {
        self.register_error(ErrorHook::new(react));
    }

    fn register_error(self, error: ErrorHook) {
        #[cfg(ruststream_alloc)]
        let hook = &mut self.ctx.after[self.at];
        #[cfg(not(ruststream_alloc))]
        let hook = self.entry;
        if hook.gate.is_some() {
            hook.error = Some(error);
        }
    }
}

/// What [`After::error`] returns: the registered `.error`, which [`then`](Self::then) can still
/// give a success half.
#[derive(Debug)]
pub struct AfterError<'ctx, 'a, C = (), S = ()> {
    #[cfg(ruststream_alloc)]
    ctx: &'ctx mut Context<'a, C, S>,
    #[cfg(ruststream_alloc)]
    at: usize,
    #[cfg(not(ruststream_alloc))]
    entry: &'ctx mut AfterHook,
    #[cfg(not(ruststream_alloc))]
    context: ContextMarker<'a, C, S>,
}

impl<C, S> AfterError<'_, '_, C, S> {
    /// Registers `fut` as the success half of the `.error` just registered: it runs once the
    /// publish the runtime makes for this delivery succeeded, and never when it failed. Where the
    /// runtime makes no publish for the delivery, it runs once the delivery is settled.
    ///
    /// The future is `Send` with the Tokio runner on; on the embedded runtime alone it carries
    /// no `Send`.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct QuoteRequest {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Outgoing, Serialize)]
    /// #[outgoing(name = "quotes")]
    /// struct Quote {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("prices", reply)]
    /// async fn quote(req: &QuoteRequest, ctx: &mut Context<'_>) -> Quote {
    ///     let id = req.id;
    ///     ctx.after(HandlerOutcome::ack())
    ///         .error(async move |failures: Failures| {
    ///             for failed in failures {
    ///                 tracing::warn!(id, error = %failed.error(), "the quote was not sent");
    ///             }
    ///         })
    ///         .then(async move { tracing::info!(id, "the quote was sent") });
    ///     Quote { id }
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    pub fn then(self, fut: impl ContinuationFuture) {
        #[cfg(ruststream_alloc)]
        {
            self.ctx.after[self.at].fut = Some(Box::pin(fut));
        }
        #[cfg(not(ruststream_alloc))]
        {
            self.entry.fut = Some(Continuation::new(fut));
        }
    }
}

/// How a decode adapter holds the delivery's context: mutably in a build that reads the
/// decode-failure mark (the harness's classification under `testing`, the consume layer's counter
/// under `otel`), shared in one that has no reader and so writes no mark.
#[cfg(any(feature = "testing", feature = "otel"))]
pub(crate) type MarkingContext<'r, 'a, C, S> = &'r mut Context<'a, C, S>;

/// See the marking counterpart: with no reader of the mark, the adapter only reads the context.
#[cfg(not(any(feature = "testing", feature = "otel")))]
pub(crate) type MarkingContext<'r, 'a, C, S> = &'r Context<'a, C, S>;

#[cfg(test)]
#[cfg(not(ruststream_alloc))]
mod fixed_tests;
#[cfg(test)]
#[cfg(ruststream_alloc)]
mod tests;
