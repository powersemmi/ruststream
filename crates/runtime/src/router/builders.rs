//! The one mount chain: the attachments a form needs before it becomes a route.
//!
//! Every publish policy a registration names is attached with one verb,
//! [`out`](RouterWith::out): [`Reply`] names the policy the value a `reply("dest")` handler
//! returns leaves through, a slot marker names one [`Out`](crate::Out) slot's, and
//! [`Retry`] names the one a deferred `retry_after` copy leaves through.
//! [`out_reply`](RouterWith::out_reply) and [`out_retry`](RouterWith::out_retry) are the same
//! call with the marker spelled out.
//!
//! The steps after a call ride the position it named - [`codec`](RouterWith::codec),
//! [`transform`](RouterWith::transform),
//! [`map_publisher`](crate::MapPublisher::map_publisher) on either kind,
//! [`batch_transform`](RouterWith::batch_transform) and
//! [`transactional`](RouterWith::transactional) on the reply alone - so the chain reads the same
//! whichever position it is filling.
//!
//! A [`Router`](super::Router) is a consuming builder, so the chain commits through an explicit
//! terminal, [`build`](RouterWith::build): `Drop` cannot return the router the registration grew
//! into. A chain left unfinished never becomes a router, so a forgotten `.build()` is a compile
//! error at the next use. A [`BrokerScope`](https://docs.rs/ruststream/latest/ruststream/runtime/struct.BrokerScope.html) opens the same chain,
//! and the app commits it through the same terminal once the `with_broker` closure returns it.

use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use ruststream_core::NameText;

use crate::codec::ActiveCodec as Codec;
use crate::retry::{
    CapOpen, DeadLetterOpen, DeclareCap, DeclareDeadLetter, DestinationLast, DestinationOpen, Retry,
};
use crate::slot::{
    AdmitsAt, BatchTransformLast, CodecLast, MapPolicyLast, NamedStep, NoOutBound, OutPosition,
    Reply, ReplyLast, ReplyStep, RequesterAt, ResponseCodecLast, ResponseCodecOpen, SlotStep,
    TransactionalLast, TransformLast, TransformPosition, TransformProbe,
};

use super::builder::RouterBroker;
use super::head::{PoisonAt, ScopeOut};
use super::local::{BodyFits, PoolFits, RouterPipe};
use super::mount::RouterMount;
use super::routes::RetryDestinationsDeclared;
use crate::handle::IntoDeclared;
use crate::settings::Declared;

/// One commit strategy of a mount chain's attachment, keyed by its `Mount` token and the chain
/// it grew on. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this registration is not ready to mount",
    label = "the attachment `{Self}` has an unfilled position",
    note = "bind every Out slot the handler declares with .out(marker, policy) before .build(); \
            an unbound one shows as `MissingSlot<..>` naming its marker"
)]
pub trait RouterCommit<Mount, R, Def>: Sized {
    /// The router the committed registration grows into.
    type Out;

    fn commit(self, def: Def, router: R) -> Self::Out;
}

/// What a transform declares about the destination at the position a chain named last: the
/// witness the `.transform(..)` step reads its output through.
type TransformWitness<Attach, N, Last, Def, B> =
    <<Attach as TransformPosition<Last, Def, B>>::Probe as TransformProbe<N>>::Witness;

/// A mount chain over one registration's attachment.
///
/// The attachment is a pair: the reply position (the broker's default until `.out(Reply, ..)`
/// names a policy, or [`NoReply`](crate::NoReply) on a handler that declares no reply)
/// and the slot tuple (one position per [`Out`](crate::Out) marker the handler declares,
/// each unbound until its `.out(marker, ..)`). `Last` is the position the chain named most
/// recently, which is what the steps after it ride; it starts as
/// [`NoOutBound`](crate::NoOutBound), where those steps do not exist.
///
/// The chain commits with [`build`](Self::build), or with the next
/// [`include`](Self::include), which commits it and mounts the next definition.
#[must_use = "a router registration is only added once .build() commits it"]
pub struct RouterWith<Mount, R, Def, Attach, Last = NoOutBound> {
    def: Def,
    attach: Attach,
    router: R,
    _mount: PhantomData<fn() -> Mount>,
    _last: PhantomData<fn() -> Last>,
}

impl<Mount, R, Def, Attach, Last> RouterWith<Mount, R, Def, Attach, Last> {
    pub(crate) fn new(def: Def, attach: Attach, router: R) -> Self {
        Self {
            def,
            attach,
            router,
            _mount: PhantomData,
            _last: PhantomData,
        }
    }

    /// Names the publish policy of one position: [`Reply`] for the value a `reply("dest")`
    /// handler returns, an [`Out`](crate::Out) slot's own marker for a slot, [`Retry`]
    /// for the deferred `retry_after` copy.
    ///
    /// `policy` is one of the broker prelude's (`Publish`, `TransactionalPublish`, ...), or a
    /// [`Bound`](crate::Bound) token wrapping one for a cross-broker target; the runtime
    /// pairs it after the brokers connect. Calls bind by marker, so their order does not matter,
    /// and each position takes exactly one: binding one twice does not compile. Omitting
    /// `.out(Reply, ..)` leaves the reply on the broker's own
    /// [`DefaultPublish`](crate::DefaultPublish) policy; omitting a slot's call does not compile;
    /// omitting `.out(Retry, ..)` leaves a `retry_after` copy on that same default policy.
    ///
    /// The steps after the call fill the rest of that position's wiring, whichever position it
    /// is: the deferred-retry copy is a slot publish like any other, so it takes the slot steps
    /// too.
    ///
    /// [`out_reply`](Self::out_reply) and [`out_retry`](Self::out_retry) are this call with the
    /// marker spelled out.
    // The unit marker drives inference, so it travels by value to keep the call site
    // `.out(Reply, ..)`; the return type names the chain with the bound position.
    #[allow(clippy::needless_pass_by_value, clippy::type_complexity)]
    pub fn out<M, Policy, Index>(
        self,
        marker: M,
        policy: Policy,
    ) -> RouterWith<
        Mount,
        R,
        Def,
        <M as OutPosition<Mount, R::Broker, Attach, Policy, Index>>::Out,
        Index,
    >
    where
        R: RouterBroker,
        M: OutPosition<Mount, R::Broker, Attach, Policy, Index>,
    {
        // The marker is inference input only; its value carries no data.
        let _ = marker;
        RouterWith::new(self.def, M::bind(self.attach, policy), self.router)
    }

    /// Names the publish policy the handler's reply leaves through: [`out`](Self::out) with the
    /// [`Reply`] marker, and the same chain afterwards.
    ///
    /// # Examples
    ///
    /// The reply type fixes its destination, and the mount site names the policy the reply leaves through:
    ///
    /// ```
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Request {
    ///     id: u64,
    /// }
    ///
    /// /// The reply type fixes its destination, so the clause names none.
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "receipts")]
    /// struct Receipt {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("requests", reply)]
    /// async fn issue(req: &Request) -> Result<Receipt, HandlerOutcome> {
    ///     if req.id == 0 {
    ///         return Err(HandlerOutcome::drop());
    ///     }
    ///     Ok(Receipt { id: req.id })
    /// }
    ///
    /// fn app() -> RustStream {
    ///     RustStream::new(AppInfo::new("receipts", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(issue).out_reply(Publish)
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn out_reply<Policy>(
        self,
        policy: Policy,
    ) -> RouterWith<
        Mount,
        R,
        Def,
        <Reply as OutPosition<Mount, R::Broker, Attach, Policy, ReplyLast>>::Out,
        ReplyLast,
    >
    where
        R: RouterBroker,
        Reply: OutPosition<Mount, R::Broker, Attach, Policy, ReplyLast>,
    {
        self.out(Reply, policy)
    }

    /// Replaces the publish policy a `retry_after` copy leaves through: [`out`](Self::out) with
    /// the [`Retry`] marker, and the same chain afterwards.
    ///
    /// The position is filled already, from the broker's own
    /// [`DefaultPublish`](crate::DefaultPublish) policy, so this call is a customisation and not a
    /// requirement. It comes after [`max_attempts`](Self::max_attempts) and
    /// [`dead_letter`](Self::dead_letter). The position is an `Out` slot like any other, so the
    /// steps after it are the slot steps: [`codec`](Self::codec), [`transform`](Self::transform)
    /// and a broker's own [`map_publisher`](MapPublisher::map_publisher) settings.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn out_retry<Policy, Index>(
        self,
        policy: Policy,
    ) -> RouterWith<
        Mount,
        R,
        Def,
        <Retry as OutPosition<Mount, R::Broker, Attach, Policy, Index>>::Out,
        Index,
    >
    where
        R: RouterBroker,
        Retry: OutPosition<Mount, R::Broker, Attach, Policy, Index>,
    {
        self.out(Retry, policy)
    }

    /// Caps the deliveries one message of this registration gets, counting the first.
    ///
    /// A delivery that has used them up is not retried: it goes to the destination
    /// [`dead_letter`](Self::dead_letter) names, and where the registration names none it is
    /// rejected, which keeps the broker's own dead-letter policy in play where one is configured.
    /// The count is the broker's own where the transport keeps one
    /// ([`IncomingMessage::redelivery_count`](crate::IncomingMessage::redelivery_count)) and the
    /// framework's `x-ruststream-retry-count` header otherwise, never both. A subscription mode
    /// whose [`CountsDeliveries::uncounted`](crate::CountsDeliveries::uncounted) says it keeps no
    /// count is read by the header alone.
    ///
    /// A cap needs a source of the count: the broker counts the deliveries of the subscription
    /// and its descriptor declares [`Counted`](crate::Counted), or the retry copy carries a header
    /// the subscription reads back. Where the types at the mount site rule out both
    /// ([`Bare`](crate::Bare)), the registration does not compile, `max_attempts(1)` included;
    /// a lone [`dead_letter`](Self::dead_letter) does. Where only a value rules both out, the
    /// destination's name or the subscription's mode, the service refuses to start a cap above
    /// one: a single attempt needs no count.
    ///
    /// Declared once per registration, before `out_retry(policy)` names the publisher the copies
    /// leave through. Where the broker applies a delivery limit itself, the subscription
    /// descriptor takes the declaration into its own topology and this process publishes nothing.
    ///
    /// A broker with native delayed redelivery gets a `retry_after` delay only while the delivery
    /// is below the cap: the count is read first, and a delivery at the cap goes to the
    /// dead-letter destination or is rejected rather than coming back. The same one count is read
    /// there, so the cap holds where the broker holds the message back itself and where its crate
    /// honours the delay by publishing a copy that carries the framework's header.
    ///
    /// An immediate [`retry`](crate::HandlerOutcome::retry) obeys the cap too. On a
    /// transport that counts its own redeliveries it stays the broker's requeue; on one that
    /// counts none the runtime republishes the delivery at once so the count travels with it, so
    /// under a cap an immediate retry is no longer a broker requeue.
    ///
    /// One limit: where the broker keeps no count, a transform that names the destination of a copy
    /// has to name destinations that take headers, because a copy sent to any other name leaves
    /// without its count and is only logged as a warning.
    ///
    /// A function generic over its descriptor that declares a cap or a dead letter also states in
    /// its bounds the `Copies` the descriptor declares, with the connected type of the broker for
    /// `C`. Where the runtime counts with a header, that is
    /// `S: SubscriptionSource<C, Copies = AddressedCopies>`. Where the broker counts, as the
    /// in-memory broker does, it is
    /// `S: SubscriptionSource<C, Copies = Counted<AddressedCopies>> + CountsDeliveries<C>`.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(not(feature = "json"))]
    /// # fn main() {}
    /// # #[cfg(feature = "json")]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::runtime::{AppInfo, HandlerOutcome, Router, RouterDef, RustStream};
    /// use ruststream::{nonzero, subscriber};
    /// use ruststream::testing::TestApp;
    /// # #[derive(ruststream::Outgoing, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    /// # struct Order { id: u64 }
    ///
    /// #[subscriber("orders")]
    /// async fn reconcile(order: &Order) -> HandlerOutcome {
    ///     let _ = order.id;
    ///     HandlerOutcome::retry()
    /// }
    ///
    /// fn routes() -> impl RouterDef<MemoryBroker> {
    ///     Router::<MemoryBroker>::new()
    ///         .include(reconcile)
    ///         .max_attempts(nonzero!(5u32))
    ///         .dead_letter("orders.dead")
    ///         .build()
    /// }
    ///
    /// let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
    ///     .with_broker(MemoryBroker::new(), |b| b.include_router(routes()));
    /// let tb = TestApp::start(app).await?;
    /// let order = Order { id: 7 };
    /// let broker = tb.broker::<MemoryBroker>();
    /// broker.message(&order).to("orders").publish().await?;
    /// tb.settle().await?;
    ///
    /// // Five attempts in all, then the dead-letter destination.
    /// tb.broker::<MemoryBroker>()
    ///     .subscriber("orders")
    ///     .assert_called(5);
    /// tb.broker::<MemoryBroker>()
    ///     .published::<Order>("orders.dead")
    ///     .assert_called_once();
    /// # Ok(())
    /// # }
    /// ```
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn max_attempts(
        self,
        attempts: NonZeroU32,
    ) -> RouterWith<Mount, R, Def, <Attach as DeclareCap>::Out, Last>
    where
        Attach: DeclareCap<Step: CapOpen>,
    {
        RouterWith::new(self.def, self.attach.declare_cap(attempts), self.router)
    }

    /// Names where a delivery of this registration goes once its attempts run out.
    ///
    /// A plain destination, the way a reply's is: a name template does not resolve here, because
    /// nothing binds its placeholders. The delivery is republished there as it arrived - payload
    /// and headers, with the retry-count header incremented - so a dead-letter consumer reads the
    /// message the handler could not process. A destination that takes no headers gets the payload
    /// alone. The generated `AsyncAPI` document reports it as a channel this registration
    /// publishes to.
    ///
    /// Declared on its own, without [`max_attempts`](Self::max_attempts), it takes over every
    /// copy: a handler that asks for a retry has its delivery sent there instead of back to the
    /// subscription. The exception is a `retry_after` on a broker that holds a delay itself: the
    /// delivery goes back to the broker.
    ///
    /// So a lone dead letter allows one attempt and needs no count. It compiles and starts where
    /// nothing counts, over [`Bare`](crate::Bare) included, while
    /// [`max_attempts`](Self::max_attempts) does not compile there. Beside a cap, the cap's rules
    /// hold.
    ///
    /// Declared once per registration, before `out_retry(policy)`. Where the broker applies a
    /// dead-letter destination itself, the subscription descriptor takes the declaration into its
    /// own topology - and only when a cap is declared beside it, because a native dead-letter
    /// policy needs both.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(not(feature = "json"))]
    /// # fn main() {}
    /// # #[cfg(feature = "json")]
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use ruststream::memory::MemoryBroker;
    /// use ruststream::runtime::{AppInfo, HandlerOutcome, Router, RouterDef, RustStream};
    /// use ruststream::{nonzero, subscriber};
    /// use ruststream::testing::TestApp;
    /// # #[derive(ruststream::Outgoing, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    /// # struct Order { id: u64 }
    ///
    /// #[subscriber("orders")]
    /// async fn reconcile(order: &Order) -> HandlerOutcome {
    ///     // The ledger cannot be reached yet, so a later delivery may find it. The cap ends the
    ///     // attempts, and the order goes to the dead-letter destination.
    ///     let _ = order.id;
    ///     HandlerOutcome::retry()
    /// }
    ///
    /// fn routes() -> impl RouterDef<MemoryBroker> {
    ///     Router::<MemoryBroker>::new()
    ///         .include(reconcile)
    ///         .max_attempts(nonzero!(3u32))
    ///         .dead_letter("orders.dead")
    ///         .build()
    /// }
    ///
    /// let app = RustStream::new(AppInfo::new("billing", "0.1.0"))
    ///     .with_broker(MemoryBroker::new(), |b| b.include_router(routes()));
    /// let tb = TestApp::start(app).await?;
    /// let order = Order { id: 7 };
    /// let broker = tb.broker::<MemoryBroker>();
    /// broker.message(&order).to("orders").publish().await?;
    /// tb.settle().await?;
    ///
    /// tb.broker::<MemoryBroker>()
    ///     .published::<Order>("orders.dead")
    ///     .assert_called_once();
    /// # Ok(())
    /// # }
    /// ```
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn dead_letter(
        self,
        destination: impl Into<NameText>,
    ) -> RouterWith<Mount, R, Def, <Attach as DeclareDeadLetter>::Out, Last>
    where
        Attach: DeclareDeadLetter<Step: DeadLetterOpen>,
    {
        RouterWith::new(
            self.def,
            self.attach.declare_dead_letter(destination.into()),
            self.router,
        )
    }

    /// Names where the copies of the position named last go: a plain destination, as a reply's
    /// is, and a name template does not resolve here because nothing binds its placeholders.
    ///
    /// Only the deferred-retry position takes one, and only right after `out_retry(policy)`
    /// named it, so a reader sees what the destination belongs to. A descriptor that addresses
    /// its own subscription already answers, and this overrides that answer; a descriptor that
    /// addresses nothing - a wildcard subject, an MQTT filter, a pattern, a list of topics - has
    /// no answer, so naming the publisher and then the destination is what such a registration
    /// owes. The other way is a transform that names the destination per delivery, and the two
    /// are mutually exclusive, as a declared reply and a naming transform are.
    ///
    /// The chain refuses a registration that names neither where it commits, at `.build()` or
    /// at the next `.include(..)`, on a router and on a broker scope alike.
    ///
    /// A name given here is a channel the registration sends to, and the generated `AsyncAPI`
    /// document reports it with a `send` operation. The address a descriptor takes its own
    /// copies back at is not reported: it is the subscription's own channel, which the document
    /// already carries.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[cfg(feature = "json")]
    /// # fn build() {
    /// use ruststream::memory::{MemoryBroker, MemoryPublish};
    /// use ruststream::runtime::{HandlerOutcome, Router, RouterDef};
    /// use ruststream::subscriber;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    ///
    /// #[subscriber("orders")]
    /// async fn reconcile(order: &Order) -> HandlerOutcome {
    ///     let _ = order.id;
    ///     HandlerOutcome::retry()
    /// }
    ///
    /// fn routes() -> impl RouterDef<MemoryBroker> {
    ///     Router::<MemoryBroker>::new()
    ///         .include(reconcile)
    ///         .out_retry(MemoryPublish)
    ///         .to("orders.retry")
    ///         .build()
    /// }
    /// # }
    /// ```
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn to(
        self,
        destination: impl Into<NameText>,
    ) -> RouterWith<Mount, R, Def, <Attach as DestinationLast<Last>>::Out, Last>
    where
        Attach: DestinationLast<Last, Step: DestinationOpen>,
    {
        RouterWith::new(
            self.def,
            self.attach.destination_last(destination.into()),
            self.router,
        )
    }

    /// Encodes what leaves the position named last with `codec` instead of the registration
    /// surface's own.
    ///
    /// Named once per position: the codec slot the call fills is filled, so a second one does not
    /// compile. A byte-for-byte ([`Serialized`](crate::Serialized)) reply carries its own
    /// bytes and has no codec position at all.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn codec<Cd>(
        self,
        codec: Cd,
    ) -> RouterWith<Mount, R, Def, <Attach as CodecLast<Cd, Last>>::Out, Last>
    where
        Attach: CodecLast<Cd, Last, Step: NamedStep>,
    {
        RouterWith::new(self.def, self.attach.codec_last(codec), self.router)
    }

    /// Reads the responses to the requests of the slot named last with `codec`, where the
    /// responding service writes another format than it reads.
    ///
    /// The slot's own codec, the one [`codec`](Self::codec) names, goes on encoding what leaves
    /// through it, and reads the responses too where this step is absent. One request takes another
    /// codec at the call, with [`Request::codec`](crate::Request::codec). The generated document
    /// reports the media type of `codec` for the responses.
    ///
    /// Named once per slot, before or after its `.codec(..)`, and only for a slot whose policy
    /// sends requests.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[cfg(all(feature = "json", feature = "cbor"))]
    /// # mod demo {
    /// use ruststream::codec::{CborCodec, JsonCodec};
    /// use ruststream::memory::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Deserialize)]
    /// struct Quote {
    ///     price: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "quotes.request", response = Quote)]
    /// struct QuoteRequest {
    ///     id: u64,
    /// }
    ///
    /// #[derive(OutSlot)]
    /// #[publishes(QuoteRequest)]
    /// struct Pricing;
    ///
    /// #[subscriber("orders")]
    /// async fn price(order: &Order, Out(pricing): Out<impl Requester, Pricing>) -> HandlerOutcome {
    ///     match pricing.message(&QuoteRequest { id: order.id }).request().response().await {
    ///         Ok(quote) => {
    ///             tracing::info!(order.id, quote.price, "priced");
    ///             HandlerOutcome::ack()
    ///         }
    ///         Err(_) => HandlerOutcome::retry(),
    ///     }
    /// }
    ///
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
    ///         b.include(price)
    ///             .out(Pricing, Request)
    ///             .codec(JsonCodec)
    ///             .response_codec(CborCodec)
    ///     })
    /// }
    /// # }
    /// # fn main() {}
    /// ```
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn response_codec<Rd>(
        self,
        codec: Rd,
    ) -> RouterWith<Mount, R, Def, <Attach as ResponseCodecLast<Rd, Last>>::Out, Last>
    where
        R: RouterBroker,
        Rd: Codec,
        Attach: ResponseCodecLast<Rd, Last, Step: SlotStep, Position: ResponseCodecOpen>
            + RequesterAt<Last, R::Broker>,
    {
        RouterWith::new(
            self.def,
            self.attach.response_codec_last(codec),
            self.router,
        )
    }

    /// Composes a static [`PublishTransform`](crate::PublishTransform) onto everything
    /// that leaves the position named last, of that position's own
    /// [`ContextKind`](crate::ContextKind): a reply hands the transform the delivery it
    /// answers, a slot hands it the slot's name.
    ///
    /// The step repeats and they run in the order the chain writes them, so a chain names as many
    /// as it likes per position:
    /// `.out(Reply, Publish).transform(StampSource).out(Audit, Publish).transform(Envelope)`.
    /// Before any `.out(..)` the step has no position to ride, and the call fails naming the fix.
    ///
    /// A transform declaring
    /// [`Destination = Names`](crate::PublishTransform::Destination) needs the position to
    /// offer that right, and the call fails here when it does not: the reply type already declares
    /// its channel, the replies are a batch's, the right has been taken by an earlier transform, or
    /// the slot's `#[publishes(..)]` dictionary contains a type that fixes its own channel.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn transform<N>(
        self,
        transform: N,
    ) -> ScopeOut<
        R,
        TransformWitness<Attach, N, Last, Def, R::Broker>,
        RouterWith<Mount, R, Def, <Attach as TransformLast<N, Last>>::Out, Last>,
    >
    where
        R: RouterBroker + PoisonAt,
        Attach: TransformLast<N, Last, Step: NamedStep>
            + AdmitsAt<N, Last, Mount, Def, R::Broker>
            + TransformPosition<Last, Def, R::Broker>,
        <Attach as TransformPosition<Last, Def, R::Broker>>::Probe: TransformProbe<N>,
    {
        // Read through the transform at its position, so on a scope's chain a transform that does
        // not fit leaves the chain with no type, and the step above is the one error.
        R::poison(RouterWith::new(
            self.def,
            self.attach.transform_last(transform),
            self.router,
        ))
    }

    /// Composes a [`BatchPublishTransform`](crate::BatchPublishTransform) onto every
    /// reply of a batch (`&[T]` plus `reply(..)`), after the per-message stack. Wrap a
    /// per-message transform with [`for_batch`](crate::for_batch) to reuse it here.
    ///
    /// Reply-only: a slot publish is one message with no batch to run a batch transform over.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn batch_transform<N>(
        self,
        transform: N,
    ) -> RouterWith<Mount, R, Def, <Attach as BatchTransformLast<N, Last>>::Out, Last>
    where
        Attach: BatchTransformLast<N, Last, Step: ReplyStep>,
    {
        RouterWith::new(
            self.def,
            self.attach.batch_transform_last(transform),
            self.router,
        )
    }

    /// Publishes a batch's replies inside one broker transaction: they all become visible
    /// atomically on commit, or none of them do.
    ///
    /// The policy's live publisher has to be a
    /// [`TransactionalPublisher`](crate::TransactionalPublisher), which the pairing checks against
    /// the chain's own broker; a one-message reply has no batch to make atomic, so the wiring only
    /// mounts on the batch forms. Reply-only, for the same reason
    /// [`batch_transform`](Self::batch_transform) is.
    #[allow(clippy::type_complexity)] // the chain's own state; an alias would hide the position
    pub fn transactional(
        self,
    ) -> RouterWith<Mount, R, Def, <Attach as TransactionalLast<Last>>::Out, Last>
    where
        Attach: TransactionalLast<Last, Step: ReplyStep>,
    {
        RouterWith::new(self.def, self.attach.transactional_last(), self.router)
    }

    /// Adds the registration to the router, with whatever the chain attached - the broker's own
    /// [`DefaultPublish`](crate::DefaultPublish) policy for a reply no `.out(Reply, ..)` named.
    ///
    /// This is also where a registration that bound the deferred-retry position over a
    /// subscription which addresses nothing, and then named no destination for the copies, is
    /// refused.
    #[allow(clippy::type_complexity)] // the commit's own output; an alias would hide the router
    pub fn build(self) -> <Attach as RouterCommit<Mount, R, Def>>::Out
    where
        Attach: RouterCommit<Mount, R, Def, Out: RetryDestinationsDeclared>,
    {
        self.attach.commit(self.def, self.router)
    }

    /// Commits the registration and mounts the next definition: `.build().include(def)`, so a
    /// mount with steps is followed directly by the next one.
    ///
    /// It exists where [`build`](Self::build) does, so a chain with an unbound position still
    /// does not compile.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[cfg(feature = "json")]
    /// # mod demo {
    /// use ruststream::memory::prelude::*;
    /// # #[derive(serde::Deserialize)]
    /// # struct Order { id: u64 }
    /// # #[derive(serde::Serialize, ruststream::Outgoing)]
    /// # struct Receipt { id: u64 }
    ///
    /// #[subscriber("orders", reply("receipts"))]
    /// async fn confirm(order: &Order) -> Receipt {
    ///     Receipt { id: order.id }
    /// }
    ///
    /// #[subscriber("audit")]
    /// async fn audit(order: &Order) -> HandlerOutcome {
    ///     let _ = order.id;
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn routes() -> impl RouterDef<MemoryBroker> {
    ///     Router::<MemoryBroker>::new()
    ///         .include(confirm)
    ///         .out_reply(Publish)
    ///         .include(audit)
    /// }
    /// # }
    /// ```
    #[allow(clippy::type_complexity)] // the next mount's own output; an alias would hide it
    pub fn include<Next, Mk>(
        self,
        def: Next,
    ) -> <<Next::Decl as Declared>::Form as RouterMount<
        <Attach as RouterCommit<Mount, R, Def>>::Out,
        <Next::Decl as Declared>::Settings,
    >>::Out
    where
        Attach: RouterCommit<Mount, R, Def, Out: RetryDestinationsDeclared>,
        Next: IntoDeclared<Mk> + BodyFits<R::Pipe, Mk>,
        R: RouterPipe,
        <Next::Decl as Declared>::Settings: PoolFits<R::Pipe>,
        <Next::Decl as Declared>::Form: RouterMount<
                <Attach as RouterCommit<Mount, R, Def>>::Out,
                <Next::Decl as Declared>::Settings,
            >,
    {
        <<Next::Decl as Declared>::Form as RouterMount<_, <Next::Decl as Declared>::Settings>>::begin(
            def.into_declared().declare(),
            self.build(),
        )
    }
}

impl<Mount, R, Def, Attach, Last> fmt::Debug for RouterWith<Mount, R, Def, Attach, Last> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RouterWith").finish_non_exhaustive()
    }
}

/// Replaces the publish policy of the position a mount chain named last, keeping every step the
/// chain already filled: the hook a broker crate layers its own publisher settings on.
///
/// The publish-side mirror of
/// [`map_source`](crate::SubscriberSettings::map_source). Core cannot know that a publish
/// has an exchange, a partition key or a confirm mode, so the broker declares a trait over the
/// mount chain bound to its own policy type and implements each method as one `map_publisher`
/// call. The bound means those methods simply do not exist on a chain that named another broker's
/// policy - or none at all.
///
/// A mount site then reads `b.include(confirm).out(Reply, StreamPublish::default()).stream("ORDERS")`,
/// and the same one impl serves the reply position and every slot, on a router and on a broker
/// scope alike.
///
/// # Examples
///
/// ```
/// use ruststream::runtime::MapPublisher;
///
/// /// A broker's publish policy: the mode, plus the options that shape it. Freely
/// /// constructible, because it holds no connection.
/// #[derive(Debug, Clone, Default)]
/// pub struct StreamPublish {
///     stream: Option<String>,
///     expect_last_sequence: Option<u64>,
/// }
///
/// /// What the broker crate ships next to it: the publisher's own settings, reachable wherever
/// /// a mount chain named that policy.
/// pub trait StreamPublishSettings: Sized {
///     /// Publishes into `stream` rather than letting the server pick by subject.
///     fn stream(self, stream: impl Into<String>) -> Self;
///
///     /// Rejects the publish unless the stream's last sequence is `seq`.
///     fn expect_last_sequence(self, seq: u64) -> Self;
/// }
///
/// // Each method is one `map_publisher` call: take the policy the chain carries, set the
/// // option on it, hand it back. Everything else the chain named stays where it was.
/// impl<T: MapPublisher<Policy = StreamPublish>> StreamPublishSettings for T {
///     fn stream(self, stream: impl Into<String>) -> Self {
///         let stream = stream.into();
///         self.map_publisher(move |mut policy| {
///             policy.stream = Some(stream);
///             policy
///         })
///     }
///
///     fn expect_last_sequence(self, seq: u64) -> Self {
///         self.map_publisher(move |mut policy| {
///             policy.expect_last_sequence = Some(seq);
///             policy
///         })
///     }
/// }
/// ```
pub trait MapPublisher: Sized {
    /// The policy the position a mount chain named last carries.
    type Policy;

    /// Replaces it with what the broker's own settings made of it.
    ///
    /// The replacement is the same policy type: a broker's publisher settings are that policy's
    /// own fields (an exchange, a partition key, a confirm mode), while a different policy type
    /// is a different publish mode and belongs in the `.out(marker, policy)` call itself.
    // No `#[must_use]`, unlike what the lint asks for: the steps beside it on the chain carry
    // none either, because a scope registration commits when its guard drops at the end of the
    // statement. The attribute would fire on
    // `b.include(confirm).out(Reply, Publish).stream("ORDERS");`, which is correct as written,
    // and a broker's settings trait built on this hook would have to carry the same false
    // positive at every one of its own methods. What genuinely must be used - a router chain, and
    // a scope chain with unbound slots - says so on its own type instead.
    #[allow(clippy::return_self_not_must_use)]
    fn map_publisher(self, f: impl FnOnce(Self::Policy) -> Self::Policy) -> Self;
}

impl<Mount, R, Def, Attach, Last> MapPublisher for RouterWith<Mount, R, Def, Attach, Last>
where
    Attach: MapPolicyLast<Last, Step: NamedStep>,
{
    type Policy = Attach::Policy;

    fn map_publisher(self, f: impl FnOnce(Self::Policy) -> Self::Policy) -> Self {
        Self::new(self.def, self.attach.map_policy_last(f), self.router)
    }
}

use super::mount::DefaultReply;
use crate::slot::NoReply;

/// The attachment a reply-only form starts with: the broker's default policy, no slots.
pub(crate) type ReplyOnly = (DefaultReply, ());

/// The attachment a slot-only form starts with: no reply position, one unbound slot per marker.
pub(crate) type SlotsOnly<Slots> = (NoReply, Slots);

/// The attachment a reply-and-slots form starts with.
pub(crate) type ReplyAndSlots<Slots> = (DefaultReply, Slots);

/// The chain a reply-only form hands back.
pub type RouterPublishing<Mount, R, Def> = RouterWith<Mount, R, Def, ReplyOnly>;

/// The chain a slot-carrying form hands back.
pub type RouterOut<Mount, R, Def, Slots> = RouterWith<Mount, R, Def, SlotsOnly<Slots>>;

/// The chain a reply-and-slots form hands back.
pub type RouterPublishingOut<Mount, R, Def, Slots> =
    RouterWith<Mount, R, Def, ReplyAndSlots<Slots>>;
