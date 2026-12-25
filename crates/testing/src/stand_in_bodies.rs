//! What a stand-in is made of on every runner: the closures' handler bodies, the definitions they
//! go into, and what a response can be.

use std::future;
use std::marker::PhantomData;

use ruststream_core::{CallerName, DestinationForm, MaybeSend, MaybeSendSync, OutgoingDestination};
use ruststream_runtime::{
    AllOpen, Axis, Context, DestinationOffer, Handle, HandleValue, HandlerOutcome, Input,
    IntoSource, NamedDest, Names, OneByOne, ReplyValue, Sealed, SubscriberBuilder, Undocumented,
    Verdict,
};
use serde::Serialize;

/// The definition of a stand-in that only takes messages.
pub(crate) type PlainDefinition<In, Body, Source> = SubscriberBuilder<
    Sealed<HandleValue<<In as Input>::Axis, (), (), (), Body, Undocumented>>,
    <Source as IntoSource>::Source,
    AllOpen,
>;

/// The definition of a stand-in that responds.
pub(crate) type ReplyDefinition<In, R, Body, Source> = SubscriberBuilder<
    Sealed<ReplyValue<HandleValue<<In as Input>::Axis, R, (), (), Body, Undocumented>, NamedDest>>,
    <Source as IntoSource>::Source,
    AllOpen,
>;

/// Marks a finished chain as what [`BrokerStandIns::include`] mounts.
#[doc(hidden)]
#[derive(Debug)]
pub struct ByChain;

/// Marks a handler definition as what [`BrokerStandIns::include`] mounts.
#[doc(hidden)]
#[derive(Debug)]
pub struct ByDefinition<Mk>(PhantomData<Mk>);

/// What a stand-in can respond with: a message of the service that the publish names, the way a
/// reply handler with [`ToRequester`] returns it.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "a stand-in cannot respond with `{Self}`",
    note = "a response is a `Serialize` type that derives `Outgoing` without a name of its own: \
            the address the request carries is where it goes"
)]
pub trait StandInResponse:
    Serialize + OutgoingDestination<Form: NamedByRequest<Self>> + Send + Sync + 'static
{
}

impl<R> StandInResponse for R where
    R: Serialize + OutgoingDestination<Form: NamedByRequest<R>> + Send + Sync + 'static
{
}

/// The destination form of a response `R`: one that leaves the name to the request.
// Why a trait rather than `Form = CallerName`: the refusal of a type that names itself has to
// say what to change, and an equality reports only a type mismatch.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "a stand-in cannot respond with `{R}`: it fixes the name it is published to",
    note = "drop `name = ..` from its `#[outgoing(..)]`: a response goes to the address the \
            request carries"
)]
pub trait NamedByRequest<R: ?Sized>: DestinationForm + DestinationOffer<Offer = Names> {}

impl<R: ?Sized> NamedByRequest<R> for CallerName {}

/// Whether `reply_to` is an address a response can be sent to, the rule [`ToRequester`] applies.
fn names_an_address(reply_to: Option<&str>) -> bool {
    let named = reply_to.filter(|name| !name.is_empty());
    // Without `alloc` a name has to fit the room a sent name travels in.
    #[cfg(not(ruststream_alloc))]
    let named = named.and_then(ruststream_core::sent_name);
    named.is_some()
}

/// The body of [`BrokerStandIns::respond`].
#[doc(hidden)]
#[derive(Debug)]
pub struct Respond<F> {
    pub(crate) response: F,
}

impl<In, R, F, Ctx, State> Handle<In, R, (), Ctx, State> for Respond<F>
where
    In: Input<Axis: Axis<Family = OneByOne>>,
    R: MaybeSend,
    F: Fn(&In) -> R + MaybeSendSync,
    Ctx: MaybeSend,
    State: MaybeSendSync,
{
    fn handle(
        &self,
        input: &In,
        (): &(),
        ctx: &mut Context<'_, Ctx, State>,
    ) -> impl Future<Output = Verdict<In, R>> + MaybeSend {
        let response = (self.response)(input);
        // An error verdict is what skips the publish.
        future::ready(if names_an_address(ctx.headers().reply_to()) {
            Ok(response)
        } else {
            Err(HandlerOutcome::ack())
        })
    }
}

/// The body of [`BrokerStandIns::receive`].
#[doc(hidden)]
#[derive(Debug)]
pub struct Receive<F> {
    pub(crate) settle: F,
}

impl<In, F, Ctx, State> Handle<In, (), (), Ctx, State> for Receive<F>
where
    In: Input<Axis: Axis<Family = OneByOne>>,
    F: Fn(&In) -> HandlerOutcome + MaybeSendSync,
{
    fn handle(
        &self,
        input: &In,
        (): &(),
        _ctx: &mut Context<'_, Ctx, State>,
    ) -> impl Future<Output = Verdict<In, ()>> + MaybeSend {
        future::ready(Err((self.settle)(input)))
    }
}
