//! What one registration owes its retries at startup: the publisher a copy of a delivery leaves
//! through, where such a copy goes, and the declaration the mount site made.
//!
//! A copy needs a destination, and a subscription's own name is not one: where a subscription and
//! a publish destination are separate resources (a Pub/Sub subscription and its topic), a copy
//! published under the subscription's name reaches nothing. Which of the two a descriptor is, and
//! whether it can name the destination at all, is its own type
//! ([`SubscriptionSource::Copies`](crate::SubscriptionSource::Copies)), so the mount site is told
//! at compile time and nothing here refuses to start over an address.

#[cfg(any(ruststream_alloc, feature = "testing"))]
use alloc::sync::Arc;
#[cfg(ruststream_alloc)]
use core::any::type_name;
#[cfg(ruststream_alloc)]
use core::error::Error as StdError;
use core::fmt;
use core::future::ready;
use core::marker::PhantomData;
use core::mem;
#[cfg(not(ruststream_alloc))]
use ruststream_core::Cause;
use ruststream_core::NameText;
#[cfg(not(ruststream_alloc))]
use ruststream_core::diag;
use ruststream_core::diag::warn;
use ruststream_core::{MaybeSend, MaybeSendSync, MaybeSync, Places};

#[cfg(ruststream_alloc)]
use ruststream_core::diag::info;
use thiserror::Error;

#[cfg(ruststream_alloc)]
use crate::CopyPath;
use crate::Meta;
use crate::copied::{CopiedName, NoRoom, diagnostic_name, form_of, lay_over};
use crate::counts::{check_attempts, check_counts};
use crate::dispatch::{Delivery, Workers};
use crate::lifecycle::BoxError;
#[cfg(ruststream_alloc)]
use crate::metadata::PublishDescription;
#[cfg(feature = "poll-diagnostics")]
use crate::poll_diagnostics::PollDiagnostics;
use crate::publish::LeftOut;
#[cfg(test)]
#[cfg(ruststream_alloc)]
use crate::publish::PublishIdentity;
#[cfg(ruststream_alloc)]
use crate::publish::Publishes;
use crate::publish::{
    ForReply, PublishContext, PublishPipeline, PublishTransform, PublishTransformIdentity,
    keeps_headers,
};
use crate::publish_failure::Refusal;
#[cfg(all(test, ruststream_alloc))]
use crate::shared::subscription_name;
use crate::shared::{SubscriptionName, subscription_name_of};
use crate::{
    AddressedCopies, Broker, BrokerMoves, Connected, ConnectedBroker, DeclareRetryError,
    DefaultPublish, NamedCopies, OutgoingMessage, PairError, PayloadForm, PublishPolicy, Publisher,
    RedeliveryAddress, RedeliveryAddressed, RetryDeclaration, SubscriptionSource,
};

#[cfg(feature = "testing")]
use crate::testing::coordinator::{Origin, TestHooks, paired, publishing_to};

mod counted;
mod kept;

#[cfg(ruststream_alloc)]
pub(crate) use counted::counted_by_broker;
pub(crate) use counted::headers_of_copy;
pub(crate) use counted::require_count;
pub use counted::{
    CopiesThrough, CopyEnvelope, CountSource, DefaultCopies, KeepsCount, ReadsCount, SourceAnswer,
};
pub use kept::{
    AddressedCopy, AppliesDeclaration, CopyPublisher, DeclaredOn, KeepCopies, KeptAddress,
    KeptTransforms, LocalRetrySlot, NoCopies, NoCopyPath, PairCopies, PairSlot, PrepareCopy,
    SlotAddress, Undeclared,
};

/// The plain publish policy of a broker's connected form, which is what a retry copy leaves
/// through until a mount site names another.
type DefaultPolicy<B> = <Connected<B> as DefaultPublish>::Policy;

/// The live publisher that policy pairs into.
type DefaultLive<B> = <DefaultPolicy<B> as PublishPolicy<Connected<B>>>::Live;

/// The retry path of one subscription: the publisher a copy of a delivery leaves through, in its
/// concrete type, and where a copy meant for the subscription itself goes.
///
/// The destination is `None` where the mount site named none and the descriptor has none of its
/// own, which is a [`NamedCopies`] registration whose transforms name it per delivery.
#[doc(hidden)]
#[derive(Debug)]
#[cfg_attr(
    not(ruststream_alloc),
    expect(
        dead_code,
        reason = "the one-task fold mounts this registration form in a later piece; the multi-thread mount reads it"
    )
)]
pub struct RetryRoute<Retry> {
    /// The registration's retry slot, with the delivery context its transforms read left generic
    /// in the trait. A publish through it travels the mount site's transforms and the
    /// publish layers the registration is mounted under.
    pub(crate) publisher: Retry,
    pub(crate) destination: Option<SubscriptionName>,
    /// The subscription's name, which a copy's context and its diagnostics carry; shared, so a
    /// copy takes a reference count rather than a string of its own.
    pub(crate) subscription: SubscriptionName,
    /// The name of the type the handler receives, which a lost copy's diagnostic calls its
    /// message.
    pub(crate) input: &'static str,
    /// Whether a transform names each copy and only the copy's headers can carry its count to a
    /// declared cap or dead letter. Startup cannot ask about such a name, so each copy is asked.
    pub(crate) count_rides_each_name: bool,
}

impl<Retry> RetryRoute<Retry> {
    /// A route publishing through `publisher` to `destination`, for the subscription of the
    /// same name. For tests.
    #[cfg(all(test, ruststream_alloc))]
    pub(crate) fn to(publisher: Retry, destination: &str) -> Self {
        Self {
            publisher,
            destination: Some(subscription_name(destination).expect("the name fits")),
            subscription: subscription_name(destination).expect("the name fits"),
            input: "message",
            count_rides_each_name: false,
        }
    }
}

/// The retry publisher of one registration, in its concrete type.
///
/// The copy carries the delivery's own bytes, so nothing here encodes; what the publisher needs
/// is the context, because a transform on this position reads the delivery being retried. The
/// publish future is the publisher's own, held by the task that waits out the delay: no box, no
/// dynamic call. Machinery; never named directly.
#[doc(hidden)]
pub trait RetryCopies<Cx>: MaybeSendSync + 'static {
    /// Sends one copy, with the delivery it is a copy of in hand. A refused copy moves into one
    /// of `places`.
    fn publish_copy<'a, 'p: 'a>(
        &'a self,
        msg: OutgoingMessage<'a>,
        naming: CopyName,
        cx: &'a PublishContext<'a, Cx>,
        places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a;

    /// Whether a copy sent to `destination` keeps its headers. `None` is a destination a
    /// transform names per delivery, so only the publisher's payload form can answer.
    fn keeps_headers(&self, destination: Option<&str>) -> bool;

    /// Warns of the publish layers the copies `left` names leave without.
    fn warn_left_out(&self, left: LeftOut<'_>);
}

/// Who chooses the name one copy leaves under. Machinery; never named directly.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyName {
    /// A copy back to the subscription, which a transform on the position may name.
    Transformable,
    /// The same, where a declared cap or dead letter counts the copy by its headers alone.
    CountedByHeaders,
    /// A dead letter, whose name the registration declared.
    Declared,
}

/// The retry publisher of a host that has none: there is none.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum NoRetry {}

// No value of the type exists, so no method is ever called: the body is the empty match that
// proves it, the idiom `core::convert::Infallible`'s own impls use.
// The signature names the future's `Send` bound, which an `async fn` cannot state for a context
// that is not known to be `Sync`.
#[allow(clippy::uninhabited_references, clippy::manual_async_fn)]
impl<Cx> RetryCopies<Cx> for NoRetry {
    fn publish_copy<'a, 'p: 'a>(
        &'a self,
        _msg: OutgoingMessage<'a>,
        _naming: CopyName,
        _cx: &'a PublishContext<'a, Cx>,
        _places: Places<'p>,
    ) -> impl Future<Output = Result<(), Refusal<'p>>> + MaybeSend + 'a {
        async move { match *self {} }
    }

    fn keeps_headers(&self, _destination: Option<&str>) -> bool {
        match *self {}
    }

    fn warn_left_out(&self, _left: LeftOut<'_>) {
        match *self {}
    }
}

/// The live retry publisher: the leaf the policy paired into, the mount site's transform stack,
/// and the publish pipeline underneath it, the same one the registration's replies travel.
/// Machinery; never named directly.
#[doc(hidden)]
pub struct RetryLeaf<Live, Stack, Pipeline> {
    live: Live,
    stack: Stack,
    pipeline: Pipeline,
    /// The broker the retry publisher was paired against, which the copies go to.
    #[cfg(feature = "testing")]
    origin: Origin,
}

impl<Live, Stack, Pipeline> fmt::Debug for RetryLeaf<Live, Stack, Pipeline> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryLeaf").finish_non_exhaustive()
    }
}

impl<Cx, Live, Stack, Pipeline> RetryCopies<Cx> for RetryLeaf<Live, Stack, Pipeline>
where
    Cx: MaybeSendSync + 'static,
    Live: Publisher + MaybeSendSync + 'static,
    Stack: PublishTransform<ForReply<Cx>, Live::Options> + MaybeSendSync + 'static,
    Pipeline: PublishPipeline + 'static,
{
    async fn publish_copy<'a, 'p: 'a>(
        &'a self,
        msg: OutgoingMessage<'a>,
        naming: CopyName,
        cx: &'a PublishContext<'a, Cx>,
        places: Places<'p>,
    ) -> Result<(), Refusal<'p>> {
        // The publisher's own constants sit under the delivery's headers, as they do under
        // any publish through it; the transforms then see the message as it will be sent.
        let (name, payload, delivered) = msg.into_owned_parts();
        let headers = if let Some(base) = self.live.base_headers() {
            // Past the fixed room the copy cannot be built; the broker moves it instead.
            let Some(headers) = lay_over(base, &delivered) else {
                return Err(Refusal::new(NoRoom));
            };
            headers
        } else {
            // With nothing to sit over, the delivery's map is the outgoing one.
            delivered
        };
        // The copy carries the delivery's own bytes: a transport that reads them is lent
        // them, and only one that keeps them is handed a buffer of its own.
        let Some(form) = form_of::<Live::Payload>(payload) else {
            return Err(Refusal::new(NoRoom));
        };
        let mut out = <Live::Payload as PayloadForm>::rebuilt(name.into(), form, headers);
        let mut options: Option<Live::Options> = None;
        self.stack.apply(&mut out, &mut options, cx);
        // The name of a dead letter is the registration's declaration: only the name of a copy
        // back to the subscription is a transform's to choose.
        if naming == CopyName::Declared {
            out.set_name(name);
        }
        // A copy the cap cannot count is still the message, so it goes all the same.
        if naming == CopyName::CountedByHeaders && !self.live.carries_headers(out.name()) {
            warn!(
                target: "ruststream::dispatch",
                subscription = %cx.name(),
                destination = %out.name(),
                "this destination takes no headers, so the retry count is lost: the copy is sent, \
                 and `max_attempts` / `dead_letter` may never apply to it; name a destination \
                 that takes headers, or remove the declaration",
            );
        }
        // Asked here because only now are the name and the headers final. Taken out and put
        // back: the name is borrowed from the same message.
        let mut written = mem::take(out.headers_mut());
        let keeps = headers_of_copy(&self.live, &mut written, cx.name(), out.name());
        *out.headers_mut() = written;
        // What the constants did for this name, so that a layer that renames can settle them.
        out.seed_base(self.live.base_headers().map(|_| keeps));
        // A layer may still write a header, so the last step of the pipeline asks again.
        out.mark_copy();
        let publish = self.pipeline.run(&mut out, &self.live, options.as_ref());
        #[cfg(feature = "testing")]
        let publish = publishing_to(self.origin, publish);
        // The stages rewrite the message in place, so what comes back is the message that was
        // sent: its headers, and its bytes, a buffer a transform wrote included.
        let sent = publish.await;
        sent.map_err(|error| {
            let refused = Refusal::of(Pipeline::copy_error(error), &mut out, places);
            Refusal::from_sink(refused.into_sink(out.name(), |error| error))
        })
    }

    fn keeps_headers(&self, destination: Option<&str>) -> bool {
        keeps_headers(&self.live, destination)
    }

    fn warn_left_out(&self, left: LeftOut<'_>) {
        self.pipeline.warn_left_out(&self.live, left);
    }
}

/// The retry publisher of a registration that named neither a transform nor a middleware: what a
/// bare mount produces, for tests that drive the dispatch functions directly.
#[cfg(test)]
#[cfg(ruststream_alloc)]
pub(crate) fn bare_retry_publisher<P>(
    live: P,
) -> RetryLeaf<P, PublishTransformIdentity, PublishIdentity>
where
    P: Publisher + MaybeSendSync + 'static,
{
    RetryLeaf {
        live,
        stack: PublishTransformIdentity,
        pipeline: PublishIdentity,
        #[cfg(feature = "testing")]
        origin: Origin::default(),
    }
}

/// Whether a mount site may name the publisher of this descriptor's retry copies.
///
/// Implemented by the two copy paths this process publishes on: where the broker moves the
/// delivery itself there is no publisher of this process's to customise. The descriptor rides the
/// trait's parameter so the compile error names it. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "subscription descriptor `{Source}` publishes no retry copy in this process",
    label = "`out_retry(..)` has no publisher to name on this registration",
    note = "`{Source}` declares `Copies = BrokerMoves`: the broker or its client library moves \
            the delivery itself (a delivery limit with a dead-letter exchange, a subscription's \
            dead-letter policy, a redrive policy), so nothing of this process's is published for \
            it and a publish policy has nothing to shape",
    note = "declare the cap and the destination instead - `.max_attempts(n).dead_letter(\"dlq\")` \
            - and that descriptor maps them onto the broker's own mechanism"
)]
pub trait PublishesCopiesHere<Source> {}

impl<Source> PublishesCopiesHere<Source> for AddressedCopies {}
impl<Source> PublishesCopiesHere<Source> for NamedCopies {}

/// Whether this registration knows where its retry copies go.
///
/// A descriptor that addresses its own copies answers for them, and one whose broker moves the
/// delivery publishes none; a [`NamedCopies`] descriptor answers neither, so the mount site has
/// to - and this is the bound that says so. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this registration does not say where its retry copies go",
    label = "subscription descriptor `{Source}` cannot address them",
    note = "`{Source}` declares `Copies = NamedCopies`: one such subscription reads many \
            destinations (a wildcard subject, a filter, a pattern, a list of topics), so it names \
            none of them and the mount site names one",
    note = "name a fixed destination - `.out_retry(policy).to(\"orders\")` - or compose a publish \
            transform that names one per delivery, which reads the delivery being retried"
)]
pub trait CopiesAddressed<Source> {}

impl<Source> CopiesAddressed<Source> for AddressedCopies {}
impl<Source> CopiesAddressed<Source> for BrokerMoves {}

/// The retry publisher a descriptor's copy path owes every registration mounted on it.
///
/// The two paths this process publishes on owe one, paired from the broker's [`DefaultPublish`]
/// policy the way the default reply publisher is, so a `retry_after` behaves the same whether or
/// not the mount site named a policy; [`BrokerMoves`] owes none. Machinery; never named directly.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "broker `{B}` names no default publish policy, so a retry copy has nothing to \
               leave through",
    label = "this subscription's retry copies are published by the runtime",
    note = "the descriptor declares a copy path this process publishes on, so every registration \
            on it gets a retry publisher paired from `DefaultPublish`; implement `DefaultPublish` \
            on the broker's connected form, or declare `Copies = BrokerMoves` on a descriptor \
            whose deliveries the broker moves itself"
)]
pub trait CopyPathPairing<B: Broker, Cx> {
    /// The pairing this copy path owes: the broker's default publisher, or none.
    type Pairing: BoundRetry<B, Cx>;

    /// The pairing.
    fn pairing() -> Self::Pairing;
}

/// Implements the default pairing for the copy paths this process publishes on.
macro_rules! impl_default_pairing {
    ($($path:ident),+ $(,)?) => {$(
        impl<B, Cx> CopyPathPairing<B, Cx> for $path
        where
            B: Broker + 'static,
            Cx: MaybeSendSync + 'static,
            Connected<B>: DefaultPublish,
            DefaultPolicy<B>: MaybeSend + 'static,
            DefaultLive<B>: Publisher + MaybeSendSync + 'static,
        {
            type Pairing = RetryParts<DefaultPolicy<B>, PublishTransformIdentity>;

            fn pairing() -> Self::Pairing {
                RetryParts::new(DefaultPolicy::<B>::default(), PublishTransformIdentity)
            }
        }
    )+};
}

impl_default_pairing!(AddressedCopies, NamedCopies);

impl<B: Broker + 'static, Cx> CopyPathPairing<B, Cx> for BrokerMoves {
    type Pairing = NoPairing;

    fn pairing() -> NoPairing {
        NoPairing
    }
}

/// Where a copy that goes back to the subscription itself is published, read off the descriptor's
/// copy path at startup.
///
/// [`AddressedCopies`] answers from the descriptor, which is why the copy path requires
/// [`RedeliveryAddressed`]; the other two answer nothing, and the mount site is what named the
/// destination. Machinery; never named directly.
#[doc(hidden)]
pub trait CopyPathAddress<C: ConnectedBroker, Source> {
    /// Asks the descriptor, once, at startup.
    fn address(
        source: &Source,
        connected: &C,
    ) -> impl Future<Output = Result<Option<RedeliveryAddress>, C::Error>>;
}

impl<C, Source> CopyPathAddress<C, Source> for AddressedCopies
where
    C: ConnectedBroker,
    Source: RedeliveryAddressed<C> + MaybeSync,
{
    async fn address(
        source: &Source,
        connected: &C,
    ) -> Result<Option<RedeliveryAddress>, C::Error> {
        source.redelivery_address(connected).await.map(Some)
    }
}

/// Implements the "nothing to ask" half for the copy paths that name no address of their own.
macro_rules! impl_no_address {
    ($($path:ident),+ $(,)?) => {$(
        impl<C: ConnectedBroker, Source> CopyPathAddress<C, Source> for $path {
            fn address(
                _source: &Source,
                _connected: &C,
            ) -> impl Future<Output = Result<Option<RedeliveryAddress>, C::Error>> {
                ready(Ok(None))
            }
        }
    )+};
}

impl_no_address!(NamedCopies, BrokerMoves);

/// What one registration hands the runtime about its retries: the publisher a copy leaves
/// through, where the copies go, and what the mount site declared.
///
/// The publisher slot starts [`UnnamedRetry`] and is filled from one of two places - the pairing a
/// `.out_retry(policy)` named, or the descriptor's copy path, which pairs the broker's default -
/// so a registration whose subscription publishes its copies here always has one. Its type
/// follows the slot, so the retry publisher stays concrete from the mount site to the delivery.
#[doc(hidden)]
#[cfg_attr(
    not(ruststream_alloc),
    expect(
        dead_code,
        reason = "the one-task fold mounts this registration form in a later piece; the multi-thread mount reads it"
    )
)]
pub struct RetrySetup<B: Broker, Cx, Slot = UnnamedRetry> {
    publisher: Slot,
    destination: Option<NameText>,
    /// Whether the registration's transforms name the destination per delivery, so the
    /// subscription owes none of its own.
    named_per_delivery: bool,
    declaration: RetryDeclaration,
    /// The descriptor's answer to which of its modes count, read where the route list mounts;
    /// `None` on a registration that declared nothing, which is not asked.
    uncounted: Option<&'static str>,
    /// The name of the type the handler receives, read off the metadata when the slot resolves.
    input: &'static str,
    _registration: PhantomData<fn() -> (B, Cx)>,
}

// The publisher is a pairing with nothing to print; the declaration is the part worth reading.
impl<B: Broker, Cx, Slot> fmt::Debug for RetrySetup<B, Cx, Slot> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetrySetup")
            .field("destination", &self.destination)
            .field("declaration", &self.declaration)
            .finish_non_exhaustive()
    }
}

impl<B: Broker, Cx> Default for RetrySetup<B, Cx> {
    fn default() -> Self {
        Self {
            publisher: UnnamedRetry,
            destination: None,
            named_per_delivery: false,
            declaration: RetryDeclaration::new(),
            uncounted: None,
            input: "message",
            _registration: PhantomData,
        }
    }
}

/// The retry slot of a registration whose mount site named no publisher: the descriptor's copy
/// path pairs the broker's default. Machinery; never named directly.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default)]
pub struct UnnamedRetry;

/// The retry slot of a registration whose mount site named a publisher with `.out_retry(..)`.
/// Machinery; never named directly.
#[doc(hidden)]
#[derive(Debug)]
pub struct NamedRetry<Pairing>(Pairing);

/// What fills a registration's retry slot, once the descriptor's copy path is known: the pairing
/// the mount site named, or the copy path's default. Machinery; never named directly.
#[doc(hidden)]
pub trait RetrySlot<B: Broker, Cx, Copies> {
    /// The pairing the slot resolves to.
    type Resolved: BoundRetry<B, Cx>;

    /// Resolves the slot.
    fn resolve(self) -> Self::Resolved;
}

impl<B, Cx, Copies> RetrySlot<B, Cx, Copies> for UnnamedRetry
where
    B: Broker,
    Copies: CopyPathPairing<B, Cx>,
{
    type Resolved = Copies::Pairing;

    fn resolve(self) -> Self::Resolved {
        Copies::pairing()
    }
}

impl<B, Cx, Copies, Pairing> RetrySlot<B, Cx, Copies> for NamedRetry<Pairing>
where
    B: Broker,
    Pairing: BoundRetry<B, Cx>,
{
    type Resolved = Pairing;

    fn resolve(self) -> Pairing {
        self.0
    }
}

impl<B: Broker + 'static, Cx, Slot> RetrySetup<B, Cx, Slot> {
    /// Records the pairing a `.out(Retry, policy)` named, replacing the broker's default, and
    /// the destination the `.to(name)` after it gave the copies.
    #[cfg(ruststream_alloc)]
    pub(crate) fn with_publisher<Pairing>(
        self,
        publisher: Pairing,
        destination: Option<NameText>,
        named_per_delivery: bool,
    ) -> RetrySetup<B, Cx, NamedRetry<Pairing>> {
        RetrySetup {
            publisher: NamedRetry(publisher),
            // A `.to(name)` ahead of the publisher already spoke; one after it names the same
            // thing, and the chain admits only one of the two.
            destination,
            named_per_delivery,
            declaration: self.declaration,
            uncounted: self.uncounted,
            input: self.input,
            _registration: PhantomData,
        }
    }

    /// Records what `max_attempts(..)` and `dead_letter(..)` declared.
    #[cfg(ruststream_alloc)]
    pub(crate) fn with_declaration(mut self, declaration: RetryDeclaration) -> Self {
        self.declaration = declaration;
        self
    }

    /// Records what the descriptor answered about its count.
    #[cfg(ruststream_alloc)]
    pub(crate) fn with_uncounted(mut self, uncounted: Option<&'static str>) -> Self {
        self.uncounted = uncounted;
        self
    }

    /// Fills in the broker's default publisher where the mount site named none, per the
    /// descriptor's copy path, and tells `meta` what that publisher says about the channels the
    /// copies go to.
    ///
    /// The description travels with the pairing, so a declared channel is described the same
    /// whether the mount site named a publisher or took the broker's default.
    #[cfg(ruststream_alloc)]
    #[must_use]
    pub(crate) fn resolve<Copies>(self, meta: &mut Meta) -> RetrySetup<B, Cx, Slot::Resolved>
    where
        Slot: RetrySlot<B, Cx, Copies>,
    {
        let publisher = self.publisher.resolve();
        publisher.describe_copies(meta);
        RetrySetup {
            publisher,
            destination: self.destination,
            named_per_delivery: self.named_per_delivery,
            declaration: self.declaration,
            uncounted: self.uncounted,
            input: meta.input_type,
            _registration: PhantomData,
        }
    }
}

/// What one retry position bound: the policy and the mount site's transforms, waiting for the
/// connected form and for the publish pipeline the registration is mounted under.
///
/// A policy is declaration and pairs only against a connected broker, which exists after the
/// synchronous builder has run. The policy itself is kept rather than a closure over it, because
/// the two things asked of it come at different times. The document asks what the policy says
/// about a channel once the registration has named it - a `dead_letter(..)` destination, or the
/// one a `.to(name)` gave the copies - which is after the position is bound; pairing consumes the
/// policy later still, at startup. Machinery; never named directly.
#[doc(hidden)]
pub trait BoundRetry<B: Broker, Cx>: MaybeSend + 'static {
    /// The live retry publisher the pairing produces over the publish pipeline `Pipe`, in its
    /// concrete type.
    type Leaf<Pipe: PublishPipeline + Clone + MaybeSend + 'static>: RetryCopies<Cx>;

    /// Tells `meta` what the bound policy says about the channels the copies go to.
    fn describe_copies(&self, meta: &mut Meta);

    /// Pairs it against the connected broker, producing the publisher a copy leaves through
    /// `pipeline`; `None` where this registration publishes no copy.
    ///
    /// # Errors
    ///
    /// Returns the policy's own [`PairError`].
    fn pair<Pipe: PublishPipeline + Clone + MaybeSend + 'static>(
        self,
        connected: &Connected<B>,
        pipeline: Pipe,
    ) -> impl Future<Output = Result<Option<Self::Leaf<Pipe>>, PairError>>;
}

/// The pairing of a registration whose broker moves a spent delivery itself: it publishes no
/// copy. Machinery; never named directly.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct NoPairing;

impl<B: Broker + 'static, Cx> BoundRetry<B, Cx> for NoPairing {
    type Leaf<Pipe: PublishPipeline + Clone + MaybeSend + 'static> = NoRetry;

    fn describe_copies(&self, _meta: &mut Meta) {}

    fn pair<Pipe: PublishPipeline + Clone + MaybeSend + 'static>(
        self,
        _connected: &Connected<B>,
        _pipeline: Pipe,
    ) -> impl Future<Output = Result<Option<NoRetry>, PairError>> {
        ready(Ok(None))
    }
}

/// The bound retry position: the policy and the mount site's transforms. Machinery; never named
/// directly.
#[doc(hidden)]
#[derive(Debug)]
pub struct RetryParts<Policy, Stack> {
    policy: Policy,
    stack: Stack,
}

impl<Policy, Stack> RetryParts<Policy, Stack> {
    /// The position bound with `policy` and the transforms on it.
    pub(crate) const fn new(policy: Policy, stack: Stack) -> Self {
        Self { policy, stack }
    }
}

impl<B, Cx, Policy, Stack> BoundRetry<B, Cx> for RetryParts<Policy, Stack>
where
    B: Broker + 'static,
    Cx: MaybeSendSync + 'static,
    Policy: PublishPolicy<Connected<B>> + MaybeSend + 'static,
    Policy::Live: Publisher + MaybeSendSync + 'static,
    Stack: PublishTransform<ForReply<Cx>, <Policy::Live as Publisher>::Options>
        + MaybeSend
        + MaybeSync
        + 'static,
{
    type Leaf<Pipe: PublishPipeline + Clone + MaybeSend + 'static> =
        RetryLeaf<Policy::Live, Stack, Pipe>;

    fn describe_copies(
        &self,
        #[cfg_attr(not(ruststream_alloc), allow(unused_variables))] meta: &mut Meta,
    ) {
        // A retry copy carries the delivery's own bytes and goes where the registration
        // declared, so the position names neither a media type nor a destination of its own.
        #[cfg(ruststream_alloc)]
        meta.describe_copies(|channel| {
            PublishDescription::of::<Connected<B>, Policy>(&self.policy, None, false, channel)
        });
    }

    async fn pair<Pipe: PublishPipeline + Clone + MaybeSend + 'static>(
        self,
        connected: &Connected<B>,
        pipeline: Pipe,
    ) -> Result<Option<RetryLeaf<Policy::Live, Stack, Pipe>>, PairError> {
        let Self { policy, stack } = self;
        let pairing = policy.pair(connected);
        #[cfg(feature = "testing")]
        let (live, origin) = paired(connected, pairing).await;
        #[cfg(not(feature = "testing"))]
        let live = pairing.await;
        Ok(Some(RetryLeaf {
            live: live?,
            stack,
            pipeline,
            #[cfg(feature = "testing")]
            origin,
        }))
    }
}

/// What a broker scope hands each subscription it starts.
///
/// The deferred retry is a registration's own, so it is not here: this is what the whole scope
/// shares with each of its subscriptions, plus, under the `testing` feature, which subscription
/// of the app it is.
#[doc(hidden)]
pub struct ScopeDelivery {
    /// The harness's recording-and-quiescence hooks for this scope.
    #[cfg(feature = "testing")]
    hooks: Arc<TestHooks>,
    /// This broker's registration index, scoping recorded deliveries per broker.
    #[cfg(feature = "testing")]
    scope_id: usize,
    /// The subscription of the app this context was built for, identifying its records apart
    /// from those of a subscription that reports the same name.
    #[cfg(feature = "testing")]
    subscription: usize,
    /// The app's poll-time diagnostics, which every subscription registers with as it opens.
    #[cfg(feature = "poll-diagnostics")]
    poll: PollDiagnostics,
}

impl fmt::Debug for ScopeDelivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopeDelivery").finish_non_exhaustive()
    }
}

impl Default for ScopeDelivery {
    fn default() -> Self {
        Self::new()
    }
}

impl ScopeDelivery {
    /// The scope context every subscription of one broker dispatches under, outside any harness
    /// and with diagnostics of its own; [`with_harness`](Self::with_harness) and
    /// [`with_poll`](Self::with_poll) attach the app's.
    ///
    /// The harness and the diagnostics are attached by methods rather than taken here, so the
    /// signature is the same whichever features of this crate a build unifies: a runner built
    /// without them still calls it.
    #[doc(hidden)]
    #[must_use]
    pub fn new() -> Self {
        Self {
            #[cfg(feature = "testing")]
            hooks: Arc::new(TestHooks::detached()),
            #[cfg(feature = "testing")]
            scope_id: 0,
            #[cfg(feature = "testing")]
            subscription: 0,
            #[cfg(feature = "poll-diagnostics")]
            poll: PollDiagnostics::new(),
        }
    }

    /// The harness hooks this scope dispatches under, with the broker's registration index and
    /// the subscription's identity.
    #[doc(hidden)]
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn with_harness(
        mut self,
        hooks: Arc<TestHooks>,
        scope_id: usize,
        subscription: usize,
    ) -> Self {
        self.hooks = hooks;
        self.scope_id = scope_id;
        self.subscription = subscription;
        self
    }

    /// The app's poll-time diagnostics, which this scope's subscriptions register with.
    #[doc(hidden)]
    #[cfg(feature = "poll-diagnostics")]
    #[must_use]
    pub fn with_poll(mut self, poll: PollDiagnostics) -> Self {
        self.poll = poll;
        self
    }

    /// The app's poll-time diagnostics.
    #[cfg(feature = "poll-diagnostics")]
    pub(crate) const fn poll(&self) -> &PollDiagnostics {
        &self.poll
    }

    /// The harness hooks this scope dispatches under.
    #[cfg(feature = "testing")]
    pub(crate) fn hooks(&self) -> &Arc<TestHooks> {
        &self.hooks
    }

    /// This broker's registration index.
    #[cfg(feature = "testing")]
    pub(crate) fn scope_id(&self) -> usize {
        self.scope_id
    }

    /// The subscription of the app this context was built for.
    #[cfg(feature = "testing")]
    pub(crate) fn subscription(&self) -> usize {
        self.subscription
    }
}

/// A registration whose descriptor addresses no retry copies, and whose mount site named no
/// destination either.
///
/// Raised at startup, before the subscription opens, and only for that registration. A mount chain
/// that bound the retry position and named no destination does not compile; this is the
/// registration that bound nothing, whose broker's default publisher still has no address to
/// send its copies to.
// The field is named away from `source` so `thiserror` does not read it as the error's cause.
#[derive(Debug, Error)]
#[error(
    "subscription `{subscription}`: descriptor `{source_type}` declares `Copies = NamedCopies`, \
     so it addresses no retry copies, and this registration names no destination for them. Name \
     one at the mount site with `.out_retry(policy).to(\"name\")`, or compose a publish transform \
     declaring `Destination = Names` that names one per delivery"
)]
pub(crate) struct RetryDestinationError {
    /// The subscription as the registration names it.
    subscription: CopiedName,
    /// The subscription descriptor that addresses nothing.
    source_type: &'static str,
}

/// The broker refused a declaration a registration mounted by a bare name made.
///
/// Raised at startup, before the subscription opens. A name is a string: nothing at the mount
/// site says whether this broker maps a cap and a dead-letter destination onto the subscription
/// it opens under that name, so the answer comes from the broker at resolve time.
#[derive(Debug, Error)]
#[error("subscription `{subscription}`: {source}")]
pub(crate) struct RetryDeclareError {
    /// The subscription as the registration names it.
    subscription: CopiedName,
    #[source]
    source: DeclareRetryError,
}

#[cfg(ruststream_alloc)]
/// The policy bound with `.out(Retry, policy)` could not be paired with the connected broker.
///
/// Raised at startup, before the subscription opens, the way a reply policy that fails to pair is.
#[derive(Debug, Error)]
#[error(
    "subscription `{subscription}`: the deferred-retry policy bound with `out_retry` failed to \
     pair: {source}"
)]
pub(crate) struct RetryPairError {
    /// The subscription as the registration names it.
    subscription: CopiedName,
    #[source]
    source: PairError,
}

/// A failure at startup as the registration reports it: the error itself with `alloc`. Without
/// it the error is logged with the subscription it belongs to, and a `Copy` cause named `what`
/// stands in for it, because nothing here can own the error.
#[cfg(ruststream_alloc)]
pub(crate) fn startup_failure<Failure>(
    _what: &'static str,
    _subscription: &str,
    failure: Failure,
) -> BoxError
where
    Failure: StdError + Send + Sync + 'static,
{
    BoxError::from(failure)
}

/// See the `alloc` form.
#[cfg(not(ruststream_alloc))]
pub(crate) fn startup_failure(
    what: &'static str,
    subscription: &str,
    failure: impl fmt::Display,
) -> BoxError {
    diag::error!(
        target: "ruststream::startup",
        subscription = %subscription,
        what,
        error = %failure,
        "a subscription failed to open",
    );
    BoxError::from(Cause::new(what, 0))
}

#[cfg(ruststream_alloc)]
/// Opens `source`'s subscription and builds the delivery context it dispatches under.
///
/// The retry publisher is paired and the descriptor's address resolved first, against the live
/// connection, because both may have to talk to the broker (a Pub/Sub subscription is looked up
/// to learn its topic) and because a registration that cannot pair must fail before it holds an
/// open subscription. Where the mount site named a destination with `.to(name)` that is what the
/// copies use, and a descriptor that addresses its own is asked only otherwise. The declaration
/// reaches the descriptor before it subscribes, so a broker that applies the cap and the
/// destination itself declares its topology with them.
///
/// # Errors
///
/// Returns the broker's error when the address lookup or the subscription fails,
/// [`RetryPairError`] when the bound retry policy fails to pair, and [`UncountedRetryError`](counted::UncountedRetryError)
/// when the registration declared a cap above one attempt that nothing counts.
pub(crate) async fn open_subscription<B, Source, Cx, Pairing, Pipe>(
    source: Source,
    connected: &Connected<B>,
    scope: &ScopeDelivery,
    subscription: &str,
    setup: RetrySetup<B, Cx, Pairing>,
    pipeline: Pipe,
) -> Result<OpenedSubscription<Source::Subscriber, Cx, Pairing::Leaf<Pipe>>, BoxError>
where
    B: Broker + 'static,
    Cx: MaybeSendSync + 'static,
    Pairing: BoundRetry<B, Cx>,
    Source: SubscriptionSource<Connected<B>>,
    <Source::Copies as CopyPath>::Path: CopyPathAddress<Connected<B>, Source>,
    Pipe: PublishPipeline + Clone + MaybeSend + 'static,
{
    let RetrySetup {
        publisher,
        destination,
        named_per_delivery,
        declaration,
        uncounted,
        input,
        ..
    } = setup;
    check_attempts(subscription, &declaration)?;
    // A descriptor takes the declaration into itself below; a bare name has nothing to take it
    // into, so the broker answers for it here, before anything subscribes.
    source
        .declare_retry_on(connected, &declaration)
        .map_err(|err| {
            BoxError::from(RetryDeclareError {
                subscription: diagnostic_name(subscription),
                source: err,
            })
        })?;
    let paired = publisher.pair(connected, pipeline).await.map_err(|err| {
        BoxError::from(RetryPairError {
            subscription: diagnostic_name(subscription),
            source: err,
        })
    })?;
    let retry = match paired {
        Some(publisher) => {
            let destination = match destination {
                Some(named) => Some(Arc::from(named.as_ref())),
                None => <<Source::Copies as CopyPath>::Path as CopyPathAddress<
                    Connected<B>,
                    Source,
                >>::address(&source, connected)
                .await
                .map_err(BoxError::from)?
                .map(|address| Arc::from(address.as_str())),
            };
            // A descriptor that addresses its own copies answers here; one that does not leaves
            // the mount site to name them, statically or per delivery. Nothing left is a
            // registration whose copies would go nowhere: the chain refuses one that bound the
            // retry position at compile time, and one that bound nothing lands here.
            if destination.is_none() && !named_per_delivery {
                return Err(BoxError::from(RetryDestinationError {
                    subscription: diagnostic_name(subscription),
                    source_type: type_name::<Source>(),
                }));
            }
            Some(RetryRoute {
                publisher,
                destination,
                subscription: Arc::from(subscription),
                input,
                count_rides_each_name: named_per_delivery
                    && !declaration.declares_nothing()
                    && !counted_by_broker::<Source::Copies>(uncounted),
            })
        }
        None => None,
    };
    announce(subscription, &declaration, retry.is_some());
    let source = source.declare_retry(&declaration);
    let subscriber = source.subscribe(connected).await.map_err(BoxError::from)?;
    // The publisher is asked only now: a broker may learn the envelope of a name by
    // subscribing.
    if let Some(route) = &retry {
        let destination = route.destination.as_deref().filter(|_| !named_per_delivery);
        require_count::<Source::Copies, Source::Subscriber>(
            subscription,
            &declaration,
            uncounted,
            destination,
            route.publisher.keeps_headers(destination),
        )?;
        route.publisher.warn_left_out(LeftOut::new(
            subscription,
            Publishes::RetryCopies,
            destination,
        ));
        if let Some(dead_letter) = declaration.dead_letter() {
            route.publisher.warn_left_out(LeftOut::new(
                subscription,
                Publishes::DeadLetters,
                Some(dead_letter),
            ));
        }
    }
    let mut delivery = Delivery::for_subscription(scope, subscription, declaration);
    delivery.answered(uncounted);
    Ok((subscriber, delivery, retry))
}

/// What opening a registration's subscription yields: the subscriber, the context its deliveries
/// dispatch under and the retry route its copies leave through. Machinery; never named directly.
#[doc(hidden)]
pub type OpenedSubscription<Sub, Cx, Retry> = (Sub, Delivery<Cx>, Option<RetryRoute<Retry>>);

#[cfg(ruststream_alloc)]
/// Says once, at startup, what a registration declared and who applies it, so an operator reading
/// the log knows whether the cap is this process's business or the broker's.
fn announce(subscription: &str, declaration: &RetryDeclaration, publishes_copies: bool) {
    if declaration.declares_nothing() {
        return;
    }
    let max_attempts = declaration.max_attempts();
    if publishes_copies {
        info!(
            target: "ruststream::retry",
            subscription = %subscription,
            max_attempts = ?max_attempts,
            dead_letter = ?declaration.dead_letter(),
            applied_by = "runtime",
            "retry declaration; a cap applies to the copies this process publishes, and to a \
             native delayed redelivery through the broker's delivery count where the transport \
             keeps one and the framework's retry-count header otherwise, never both",
        );
    } else {
        info!(
            target: "ruststream::retry",
            subscription = %subscription,
            max_attempts = ?max_attempts,
            dead_letter = ?declaration.dead_letter(),
            applied_by = "broker",
            "retry declaration; the broker moves a spent delivery itself and applies it",
        );
    }
}

/// Opens `source`'s subscription for a route the one-task fold opens under its broker's `scope`,
/// and builds the delivery context it dispatches under; returns the name the descriptor reports
/// beside the two.
///
/// The registration's `declaration` reaches the descriptor before it subscribes, as on the
/// multi-thread runner, so a broker that applies the cap and the destination itself declares its
/// topology with them; the delivery context carries it for the copies this process publishes.
/// Under a harness the subscription is noted as one more of that broker, so its deliveries are
/// recorded under the broker and the name it subscribed with.
///
/// # Errors
///
/// The broker's refusal of the declaration or of the subscription.
// `Send` exactly where the local descriptor's subscription is: the one-task fold never sends it.
#[allow(clippy::future_not_send)]
pub(crate) async fn open_local_subscription<B, Source, Cx>(
    source: Source,
    connected: &Connected<B>,
    scope: &ScopeDelivery,
    declaration: RetryDeclaration,
    batch_size: Option<usize>,
) -> Result<(SubscriptionName, Source::Subscriber, Delivery<Cx>), BoxError>
where
    B: Broker,
    Source: SubscriptionSource<Connected<B>>,
{
    // With `alloc` every name fits, and the name cannot fail.
    #[cfg(ruststream_alloc)]
    let Ok(name) = subscription_name_of::<Connected<B>, _>(&source);
    #[cfg(not(ruststream_alloc))]
    let name = subscription_name_of::<Connected<B>, _>(&source)
        .map_err(|err| startup_failure("subscription name", source.name(), err))?;
    // A route of the one task has no workers to declare: only its batch and the sampling.
    check_counts(&name, Workers::sequential(), batch_size, scope)?;
    check_attempts(&name, &declaration)?;
    source
        .declare_retry_on(connected, &declaration)
        .map_err(|err| {
            startup_failure(
                "retry declaration",
                &name,
                RetryDeclareError {
                    subscription: diagnostic_name(&name),
                    source: err,
                },
            )
        })?;
    let source = source.declare_retry(&declaration);
    #[cfg(feature = "testing")]
    let routed = ScopeDelivery {
        hooks: Arc::clone(&scope.hooks),
        scope_id: scope.scope_id,
        subscription: scope.hooks.subscribed(scope.scope_id, &name),
        #[cfg(feature = "poll-diagnostics")]
        poll: scope.poll.clone(),
    };
    #[cfg(feature = "testing")]
    let scope = &routed;
    let delivery = Delivery::for_subscription(scope, &name, declaration);
    let subscriber = source
        .subscribe(connected)
        .await
        .map_err(|err| startup_failure("subscribe", &name, err))?;
    Ok((name, subscriber, delivery))
}

/// The delivery context for a subscriber mounted without a source: nothing describes where a
/// redelivery of it would be published, and no mount chain can bind the retry position on one, so
/// there is no retry path to build.
#[doc(hidden)]
#[must_use]
pub fn open_mounted_subscriber<Cx>(scope: &ScopeDelivery, subscription: &str) -> Delivery<Cx> {
    Delivery::for_subscription(scope, subscription, RetryDeclaration::new())
}
