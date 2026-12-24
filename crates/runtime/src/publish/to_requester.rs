//! The responding half of request and response: the ready transform that sends a reply to the
//! address its request names.

#[cfg(not(ruststream_alloc))]
use ruststream_core::diag::warn;
#[cfg(not(ruststream_alloc))]
use ruststream_core::sent_name;

#[cfg(ruststream_alloc)]
use crate::Str;

use super::{ForReply, Names, Outgoing, PublishContext, PublishTransform};

/// The header a request carries its own identity in, for a requester that matches responses by it.
const CORRELATION_ID: &str = "correlation-id";

/// Sends each reply to the address the request names, with the request's correlation id.
///
/// A handler that responds to requests mounts it on its reply: the handler returns the response,
/// and the transform reads the `reply-to` and `correlation-id` headers of the request. Every broker
/// with a [`Requester`](crate::Requester) carries both, so one mount serves any of them. The reply
/// to a message that names no address goes to the name of the mount site.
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
/// struct QuoteRequest {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Quote {
///     price: u64,
/// }
///
/// /// `quotes.unrouted` takes the response to a message that names no address.
/// #[subscriber("quotes.request", reply("quotes.unrouted"))]
/// async fn quote_price(request: &QuoteRequest) -> Quote {
///     Quote { price: request.id * 10 }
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

    // Both values travel as the buffers the delivery holds: the response takes a reference count on
    // the request's bytes. An address that is empty or not UTF-8 is none.
    #[cfg(ruststream_alloc)]
    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(reply_to) = cx.headers().get_shared("reply-to")
            && let Ok(name) = Str::try_from(reply_to)
            && !name.is_empty()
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
        let reply_to = cx.headers().reply_to().filter(|name| !name.is_empty());
        if let Some(name) = reply_to.and_then(sent_name) {
            out.set_name(name);
        }
        if let Some(id) = cx.headers().get(CORRELATION_ID)
            && out.headers_mut().insert(CORRELATION_ID, id).is_err()
        {
            warn!(
                target: "ruststream::publish",
                subscription = %cx.name(),
                "the headers of the reply have no room for the correlation id of the request",
            );
        }
    }
}
