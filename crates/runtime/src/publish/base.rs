//! The constant headers of a publisher ([`Publisher::base_headers`]): a message takes them only
//! where its destination keeps headers.

use ruststream_core::diag::warn;

use super::Outgoing;
use super::pipeline::takes_headers;
use super::sink::PublishSink;
use crate::copied::lay_over;
use crate::{EnvelopeKind, HeaderSet, PayloadForm, Publisher};

/// The constants to lay under a message for `destination`, and whether the destination takes them:
/// `None` where there are no constants, and then nothing is asked about the name.
///
/// Takes the publisher's two answers rather than the publisher, so the constants keep the
/// publisher's own borrow whichever publisher or publish sink they come from.
pub(super) fn base_for<Form: PayloadForm>(
    base: Option<&HeaderSet>,
    carries: impl FnOnce() -> bool,
) -> (Option<&HeaderSet>, Option<bool>) {
    let Some(base) = base else {
        return (None, None);
    };
    // A form without headers answers for every name, so the publisher is not called.
    let keeps = <Form::Envelope as EnvelopeKind>::CARRIES_HEADERS && carries();
    (keeps.then_some(base), Some(keeps))
}

/// [`base_for`] asked of a publish sink.
pub(super) fn sink_base<'a, Sink: PublishSink>(
    sink: &'a Sink,
    destination: &str,
) -> (Option<&'a HeaderSet>, Option<bool>) {
    base_for::<Sink::Payload>(sink.base_headers(), || sink.carries_headers(destination))
}

/// Makes the constants follow the destination the message leaves for, where a stage renamed it
/// since they were decided: taken off for a name without headers, laid under what the message has
/// for a name with them. A header whose value differs from the constant's was written for this
/// message and stays.
pub(super) fn settle_base<P: Publisher>(out: &mut Outgoing<'_>, send: &P) {
    let Some(base) = send.base_headers() else {
        return;
    };
    if !out.base_settled() {
        follow_destination(out, send, base);
    }
}

/// The rest of [`settle_base`], for a message renamed since its constants were decided.
#[cold]
#[inline(never)]
fn follow_destination<P: Publisher>(out: &mut Outgoing<'_>, send: &P, base: &HeaderSet) {
    let Some(laid) = out.base_laid() else {
        return;
    };
    let keeps = takes_headers(out, send);
    if keeps == laid {
        return;
    }
    if keeps {
        if let Some(headers) = lay_over(base, out.headers()) {
            *out.headers_mut() = headers;
        } else {
            warn!(
                target: "ruststream::dispatch",
                destination = %out.name(),
                "the publisher's constant headers do not fit beside the message's own: it is sent \
                 without them",
            );
        }
    } else {
        for (name, value) in base.iter() {
            if out.headers().get(name) == Some(value) {
                out.headers_mut().remove(name);
            }
        }
    }
    out.seed_base(Some(keeps));
}
