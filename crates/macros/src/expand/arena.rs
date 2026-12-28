//! The arena of the slots: the entry each `Out` parameter takes in the handler's body, and what
//! that entry is bound by.

use std::mem::take;

use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::punctuated::Punctuated;
use syn::{Ident, Pat, Token, Type};

use crate::runtime::Runtime;

use super::{BodyDecl, OutParam};

/// The `Body` position of one `Out` parameter's arena entry: the declared message set as a
/// type, or the unrestricted `()`.
pub(super) fn body_ty(bodies: Option<&BodyDecl<'_>>) -> TokenStream2 {
    match bodies {
        None => quote!(()),
        Some(BodyDecl::List(bodies)) => quote!((#(#bodies,)*)),
        Some(BodyDecl::Set(set)) => quote!(#set),
    }
}

/// The arena of a runtime-neutral body: one generic entry per slot, bound by its marker, its
/// declared set and the capability the body named on the entry's wire; and the bindings that
/// pick each entry by marker.
///
/// An entry is a parameter of its own, or an `impl ..` in argument position. Its bounds are written
/// short, since the compiler prints a whole `impl ..` wherever an error inside the body names it.
pub(super) struct NeutralArena {
    /// `Outs<(E0, E1, ..)>`.
    pub(super) o_ty: TokenStream2,
    /// The entry parameters, in declaration order; none for `impl ..` entries.
    pub(super) params: Vec<Ident>,
    /// Their bounds.
    pub(super) bounds: Vec<TokenStream2>,
    /// `let out = __rs_outs.slot(Marker);` per slot.
    pub(super) bindings: Vec<TokenStream2>,
}

impl NeutralArena {
    pub(super) fn of(outs: &[OutParam<'_>], name: &Ident, by_position: bool) -> Self {
        let mut entries = Vec::new();
        let mut params = Vec::new();
        let mut bounds = Vec::new();
        let mut bindings = Vec::new();
        for (index, out) in outs.iter().enumerate() {
            if by_position {
                entries.push(positional_entry(out));
            } else {
                let entry = Ident::new(&format!("__RsSlot{index}"), name.span());
                bounds.extend(named_entry_bounds(&entry, out));
                entries.push(quote!(#entry));
                params.push(entry);
            }
            bindings.push(arena_binding(out.pat, &out.marker));
        }
        Self {
            o_ty: quote!(::ruststream::runtime::Outs<(#(#entries,)*)>),
            params,
            bounds,
            bindings,
        }
    }
}

/// What one slot asks of its entry, however the entry is written.
struct EntryBounds<'a> {
    /// `Body` of the entry.
    body: TokenStream2,
    /// The capability of the wire, named through the facade: the multi-thread runner checks `Send`
    /// at its mount.
    wire: Punctuated<syn::TypeParamBound, Token![+]>,
    /// The codec a bound `Requester<Registry>` names, said of the entry; the publisher under it
    /// only sends the requests.
    response_codec: Option<Type>,
    /// Every other capability also sits on the entry itself, which forwards it through the slot
    /// (a broker grafts its own capability traits onto the entry types), so the entry passes into
    /// positions that demand it. The plain publish is the entry's own supertrait, and owned
    /// transactions open through the typed opener.
    on_entry: Vec<syn::TypeParamBound>,
    /// Whether a bound names a request, which keeps a codec to read its response with.
    requests: bool,
    /// Whether a bound names a transaction.
    transacts: bool,
    out: &'a OutParam<'a>,
}

impl<'a> EntryBounds<'a> {
    fn of(out: &'a OutParam<'a>) -> Self {
        let (capabilities, response_codec) = without_response_codec(out.bounds);
        let named = |names: &[&str]| {
            out.bounds
                .iter()
                .any(|bound| capability_named(bound, names))
        };
        Self {
            body: body_ty(out.bodies.as_ref()),
            wire: Runtime::Embassy.capability(&capabilities),
            response_codec: response_codec.filter(|_| publishes(out)),
            on_entry: capabilities
                .into_iter()
                .filter(|bound| {
                    matches!(bound, syn::TypeParamBound::Trait(_))
                        && !capability_named(bound, &["Publisher", "OwnedTransactions"])
                })
                .collect(),
            requests: named(&["Requester"]),
            transacts: named(&["TransactionalPublisher", "OwnedTransactions"]),
            out,
        }
    }

    /// The capabilities on the entry itself, its codec for responses and its transaction opener.
    fn beside(&self) -> Vec<TokenStream2> {
        let (marker, body) = (&self.out.marker, &self.body);
        let mut bounds = Vec::new();
        if let Some(codec) = &self.response_codec {
            bounds.push(quote!(::ruststream::runtime::SlotResponsesIn<#marker, #body, #codec>));
        }
        bounds.extend(self.on_entry.iter().map(|bound| quote!(#bound)));
        if self.transacts {
            bounds.push(quote!(::ruststream::runtime::SlotTransactions<#marker, #body>));
        }
        bounds
    }
}

/// The predicates of an entry that is a parameter of its own.
fn named_entry_bounds(entry: &Ident, out: &OutParam<'_>) -> Vec<TokenStream2> {
    let asked = EntryBounds::of(out);
    let (marker, body, wire) = (&out.marker, &asked.body, &asked.wire);
    let mut bounds = vec![quote! {
        #entry: ::ruststream::runtime::SlotEntry<#marker, #body, Wire: #wire>
    }];
    if publishes(out) {
        bounds.push(quote! {
            #entry: ::ruststream::runtime::SlotPublish<#marker, #body>
        });
        // An entry that publishes is a `Publisher`, hence `Clone`.
        bounds.push(quote!(#entry: ::core::clone::Clone));
        // The entry may be cloned into a continuation, which the multi-thread runner needs
        // `Send` and `'static`, publish future included. The bounds are the per-feature ones:
        // `Send` where `tokio` is on, nothing on embassy alone.
        bounds.push(quote!(#entry: 'static + ::ruststream::runtime::MaybeSendSync));
        bounds.push(quote! {
            #entry: ::ruststream::runtime::MaybeSendSink<#marker, #body>
        });
        bounds.push(quote! {
            <#entry as ::ruststream::runtime::SlotPublish<#marker, #body>>::Enc:
                ::ruststream::runtime::MaybeSendSync
        });
        // A sent request keeps a codec to read its response with, and may go on to a task of the
        // body's own.
        if asked.requests {
            bounds.push(quote! {
                <#entry as ::ruststream::runtime::ReadsResponses>::ResponseCodec:
                    'static + ::ruststream::runtime::MaybeSendSync
            });
        }
    }
    let beside = asked.beside();
    if !beside.is_empty() {
        bounds.push(quote!(#entry: #(#beside)+*));
    }
    bounds
}

/// The `impl ..` of an entry taken in argument position.
///
/// The compiler prints it whole wherever an error inside the body names the entry, so what every
/// publishing entry needs is one bound of the runtime.
fn positional_entry(out: &OutParam<'_>) -> TokenStream2 {
    let asked = EntryBounds::of(out);
    let (marker, body, wire) = (&out.marker, &asked.body, &asked.wire);
    let carrier = if !publishes(out) {
        quote!(SlotEntry)
    } else if asked.requests {
        quote!(RequestingEntry)
    } else {
        quote!(PublishingEntry)
    };
    let beside = asked.beside();
    quote!(impl ::ruststream::runtime::#carrier<#marker, #body, Wire: #wire> #(+ #beside)*)
}

/// Whether the slot's bound names a capability that publishes.
pub(super) fn publishes(out: &OutParam<'_>) -> bool {
    out.bounds.iter().any(|bound| {
        capability_named(
            bound,
            &[
                "Publisher",
                "TransactionalPublisher",
                "OwnedTransactions",
                "Requester",
                "RequestReply",
            ],
        )
    })
}

/// The capability bounds with the codec of a `Requester<Registry>` taken off, and that codec.
fn without_response_codec(
    bounds: &Punctuated<syn::TypeParamBound, Token![+]>,
) -> (Punctuated<syn::TypeParamBound, Token![+]>, Option<Type>) {
    let mut codec = None;
    let mut bounds = bounds.clone();
    for bound in &mut bounds {
        if !capability_named(bound, &["Requester"]) {
            continue;
        }
        if let syn::TypeParamBound::Trait(written) = bound
            && let Some(last) = written.path.segments.last_mut()
            && let syn::PathArguments::AngleBracketed(named) = take(&mut last.arguments)
        {
            codec = named.args.into_iter().find_map(|arg| match arg {
                syn::GenericArgument::Type(codec) => Some(codec),
                _ => None,
            });
        }
    }
    (bounds, codec)
}

/// Whether a capability bound names one of `names` by its last path segment.
fn capability_named(bound: &syn::TypeParamBound, names: &[&str]) -> bool {
    let syn::TypeParamBound::Trait(written) = bound else {
        return false;
    };
    written
        .path
        .segments
        .last()
        .is_some_and(|last| names.iter().any(|name| last.ident == name))
}

/// The body binding of one slot, unwrapping the user's `Out(..)` pattern.
fn arena_binding(pat: &Pat, marker: &TokenStream2) -> TokenStream2 {
    if let Pat::TupleStruct(tuple) = pat
        && tuple.elems.len() == 1
    {
        let inner = &tuple.elems[0];
        return quote!(let #inner = __rs_outs.slot(#marker););
    }
    quote!(let #pat = __rs_outs.slot(#marker);)
}
