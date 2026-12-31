//! What reads the responses to the requests of a slot: the codec `.response_codec(..)` names at the
//! mount site, and the slot's own where it names none.
//!
//! The choice rides the slot's publish path, the one part of a slot entry whose type the mount
//! site alone composes: [`ResponsesReadBy`] is a path with a codec for the responses, and every
//! other path leaves them to the codec of the slot.

// The shared body serves the local contract, whose futures carry no Send.
#![allow(clippy::future_not_send)]

use super::left_out::LeftOut;
use core::error::Error as StdError;

use ruststream_core::MaybeSend;

use super::{OutPipeline, PublishIdentity, PublishStack, SinkOutcome, SlotTransforms};
use crate::codec::ActiveCodec as Codec;
use crate::router::LocalPipeline;
use crate::{Mounted, OutgoingFor, Places, Publisher};

/// Which codec reads the responses of a slot whose own codec is `Enc`, as its publish path knows
/// it. Machinery; never named in user code.
#[doc(hidden)]
pub trait SlotResponseCodec<Enc> {
    /// What reads the response to a request the slot's own codec encoded.
    type ResponseCodec;

    /// The codec itself.
    fn response_codec<'a>(&'a self, codec: &'a Enc) -> &'a Self::ResponseCodec;

    /// What reads the response to a request the call encoded with `RequestCodec`.
    type ResponseOver<RequestCodec: Codec + 'static>: Codec + 'static;

    /// The codec itself.
    fn response_over<RequestCodec: Codec + 'static>(
        &self,
        codec: RequestCodec,
    ) -> Self::ResponseOver<RequestCodec>;
}

/// Implements [`SlotResponseCodec`] for the paths no `.response_codec(..)` reached: the codec that
/// encoded the request reads its response.
macro_rules! responses_in_the_codec_of_the_request {
    ($([$($params:tt)*] $path:ty),+ $(,)?) => {$(
        impl<Enc, $($params)*> SlotResponseCodec<Enc> for $path {
            type ResponseCodec = Enc;

            fn response_codec<'a>(&'a self, codec: &'a Enc) -> &'a Enc {
                codec
            }

            type ResponseOver<RequestCodec: Codec + 'static> = RequestCodec;

            fn response_over<RequestCodec: Codec + 'static>(&self, codec: RequestCodec) -> RequestCodec {
                codec
            }
        }
    )+};
}

responses_in_the_codec_of_the_request! {
    [] PublishIdentity,
    [Head, Tail] PublishStack<Head, Tail>,
    [Stack, Pipeline] SlotTransforms<Stack, Pipeline>,
    [Pipeline] LocalPipeline<Pipeline>,
}

/// A slot's publish path whose mount site named a codec for the responses: the path as it was, and
/// the codec beside it. Machinery; never named in user code.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ResponsesReadBy<Path, ResponseCodec> {
    path: Path,
    codec: ResponseCodec,
}

impl<Path, ResponseCodec> ResponsesReadBy<Path, ResponseCodec> {
    pub(crate) const fn new(path: Path, codec: ResponseCodec) -> Self {
        Self { path, codec }
    }
}

impl<Enc, Path, ResponseCodec> SlotResponseCodec<Enc> for ResponsesReadBy<Path, ResponseCodec>
where
    ResponseCodec: Codec + 'static,
{
    type ResponseCodec = ResponseCodec;

    fn response_codec<'a>(&'a self, _codec: &'a Enc) -> &'a ResponseCodec {
        &self.codec
    }

    type ResponseOver<RequestCodec: Codec + 'static> = ResponseCodec;

    fn response_over<RequestCodec: Codec + 'static>(&self, _codec: RequestCodec) -> ResponseCodec {
        self.codec.clone()
    }
}

impl<W, Path, ResponseCodec> OutPipeline<W> for ResponsesReadBy<Path, ResponseCodec>
where
    Path: OutPipeline<W>,
    ResponseCodec: Codec,
{
    type Error<E: StdError + Send + Sync + 'static> = Path::Error<E>;

    fn from_publish_error<E: StdError + Send + Sync + 'static>(err: E) -> Self::Error<E> {
        Path::from_publish_error(err)
    }

    fn withheld<E: StdError + Send + Sync + 'static>() -> Option<Self::Error<E>> {
        Path::withheld()
    }

    fn warn_slot_left_out<P: Publisher>(&self, leaf: &P, left: LeftOut<'_>) {
        self.path.warn_slot_left_out(leaf, left);
    }

    fn names_destination(&self) -> bool {
        self.path.names_destination()
    }

    // The path's own future: a frame of its own would sit between a publish and its path for
    // nothing.
    fn send<'p, P>(
        &self,
        leaf: &P,
        msg: OutgoingFor<'_, W::Payload>,
        options: Option<&P::Options>,
        places: Places<'p>,
    ) -> impl Future<Output = SinkOutcome<'p, Self::Error<P::Error>>> + MaybeSend
    where
        W: Publisher,
        P: Publisher<Options = W::Options, Payload = W::Payload>,
    {
        self.path.send(leaf, msg, options, places)
    }
}

/// What a publish path makes of the codec a bound `Requester<Named>` states: nothing where it is
/// [`Mounted`], and the very codec that reads the responses otherwise. Machinery; never named in
/// user code.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "the mount site does not read the responses of this slot with `{Named}`",
    note = "name it where the slot is mounted, with `.response_codec(..)`"
)]
pub trait MountResponseCodec<Enc, Named> {}

impl<Enc, Path> MountResponseCodec<Enc, Mounted> for Path {}

#[diagnostic::do_not_recommend]
impl<Enc, Path, Named> MountResponseCodec<Enc, Named> for Path
where
    Path: SlotResponseCodec<Enc, ResponseCodec = Named>,
    Named: Codec,
{
}
