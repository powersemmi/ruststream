//! The answering half of a question: the ready transform that sends a reply where the question
//! asked for it.

#[cfg(not(ruststream_alloc))]
use ruststream_core::diag::warn;
#[cfg(not(ruststream_alloc))]
use ruststream_core::sent_name;

#[cfg(ruststream_alloc)]
use crate::Str;

use super::{ForReply, Names, Outgoing, PublishContext, PublishTransform};

/// The header a question carries its own identity in, for a requester that matches answers by it.
const CORRELATION_ID: &str = "correlation-id";

/// Sends each reply to the address the question names, with the question's correlation id.
///
/// The step a handler that answers questions mounts on its reply: the handler returns the answer,
/// and the transform reads the `reply-to` and `correlation-id` headers of the delivery being
/// answered. Every broker that can ask carries both, so one mount answers on any of them. A
/// message that names no address is answered on the name of the mount site.
///
/// It names the destination per delivery, so the reply type leaves its own open: it derives
/// `Outgoing` without a `name`. It sets none of the broker's per-message settings.
///
/// Without `alloc` an address longer than 64 bytes counts as none.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "json")]
/// # mod demo {
/// use ruststream::memory::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Ask {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Quote {
///     price: u64,
/// }
///
/// /// `quotes.unrouted` takes the answer to a message that names no address.
/// #[subscriber("quotes.ask", reply("quotes.unrouted"))]
/// async fn quote_price(ask: &Ask) -> Quote {
///     Quote { price: ask.id * 10 }
/// }
///
/// fn app() -> RustStream {
///     RustStream::new(AppInfo::new("quotes", "0.1.0")).with_broker(MemoryBroker::new(), |b| {
///         b.include(quote_price).out_reply(Publish).transform(ToRequester)
///     })
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ToRequester;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ToRequester {
    type Destination = Names;

    // Both values travel as the buffers the delivery holds: the answer takes a reference count on
    // the question's bytes. An address that is not UTF-8 is none.
    #[cfg(ruststream_alloc)]
    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(reply_to) = cx.headers().get_shared("reply-to")
            && let Ok(name) = Str::try_from(reply_to)
        {
            out.set_name(name);
        }
        if let Some(id) = cx.headers().get_shared(CORRELATION_ID) {
            out.headers_mut()
                .insert(Str::from_static(CORRELATION_ID), id);
        }
    }

    // Both values are copied into the rooms of the reply.
    #[cfg(not(ruststream_alloc))]
    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(name) = cx.headers().reply_to().and_then(sent_name) {
            out.set_name(name);
        }
        if let Some(id) = cx.headers().get(CORRELATION_ID)
            && out.headers_mut().insert(CORRELATION_ID, id).is_err()
        {
            warn!(
                target: "ruststream::publish",
                subscription = %cx.name(),
                "the headers of the reply have no room for the correlation id of the question",
            );
        }
    }
}
