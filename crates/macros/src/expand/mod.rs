//! Expansion of the `#[subscriber]` forms: the handler signature is dissected into
//! [`HandlerParts`], then one `impl Handle` plus the value-definition wiring is generated
//! around the original function body ([`unified`]).

mod arena;
mod generics;
mod params;
mod unified;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::{Error, Expr, FnArg, Ident, ItemFn, Pat, PatType, ReturnType, Type};

use crate::parse;
use crate::parse::{
    FailurePolicyArg, SubscriberArgs, WorkersArg, doc_description, outcomes_element, position_type,
    source_tokens, vec_element,
};

use generics::Generics;
use params::{
    BodyDecl, OutParam, Shape, collect_extractors, ctx_extractor_key, from_headers_ty,
    is_context_param, message_param, split_outs, state_type, subst_elided_lifetime,
};

pub(crate) fn subscriber(args: &SubscriberArgs, func: &ItemFn) -> syn::Result<TokenStream> {
    let parts = handler_parts(args, func)?;
    Ok(unified::expand(args, &parts, func)?.into())
}

/// The pieces of the handler shared by every expansion form, extracted from the signature.
struct HandlerParts<'a> {
    vis: &'a syn::Visibility,
    name: &'a Ident,
    /// The handler's own type and const parameters.
    generics: Generics<'a>,
    block: &'a syn::Block,
    pat: &'a Pat,
    input_ty: &'a Type,
    /// The `(H, P)` arguments of a `Message<H, P>`-shaped input, when the input has that shape:
    /// the core decodes the payload and the header contract in one stage.
    pair: Option<(&'a Type, &'a Type)>,
    description: TokenStream2,
    source_expr: TokenStream2,
    ctx_param: TokenStream2,
    ctx_ty: TokenStream2,
    state_ty: Option<TokenStream2>,
    extractors: Vec<(&'a Pat, &'a Type)>,
    outs: Vec<OutParam<'a>>,
    /// What the handler consumes per invocation, inferred from its message parameter.
    shape: Shape,
    /// The builder calls the attribute's settings expand into, chained onto
    /// `SubscriberBuilder::new(..)` inside the generated `Declared::declare`.
    settings_chain: TokenStream2,
    /// The source type the declared builder ends up over: the attribute's source, wrapped in
    /// `StartAt<_, _>` when the attribute names a start position.
    settings_source_ty: TokenStream2,
    /// Which settings the attribute fixed, as the builder's `(workers, failures, position)`
    /// state tuple.
    settings_state_ty: TokenStream2,
}

/// The per-delivery context type the handler named in its `ctx: &mut Context<'_, C>` parameter,
/// projected from the first `Ctx<K>` extractor's key when there is no ctx parameter, or `()`
/// when neither names one. Threaded into the single-subscriber definition's context axis so a
/// macro handler can read broker fields by key or take them as parameters.
fn context_type(func: &ItemFn) -> TokenStream2 {
    let Some(FnArg::Typed(PatType { ty, .. })) = func.sig.inputs.get(1) else {
        return quote!(());
    };
    // The second parameter is the context only when it is `&mut Context<..>`; otherwise it is an
    // extractor, so the handler named no context type explicitly.
    if !is_context_param(ty) {
        return inferred_context_type(func);
    }
    // Dig the second generic argument (after the lifetime) out of `&mut Context<'_, C>`.
    if let Type::Reference(reference) = &**ty
        && let Type::Path(path) = &*reference.elem
        && let Some(segment) = path.path.segments.last()
        && let syn::PathArguments::AngleBracketed(args) = &segment.arguments
    {
        for arg in &args.args {
            if let syn::GenericArgument::Type(context_ty) = arg {
                return quote!(#context_ty);
            }
        }
    }
    quote!(())
}

/// The context type projected from the `Ctx<K>` extractor parameters' keys, for handlers without
/// a `&mut Context` parameter. Emitted as a fold of the keys' `CtxKey::Slot` types, so the
/// compiler resolves it whatever a key is called or imported as: a runner's handle yields to the
/// next key, and the first key that names a context sets it. Further `Ctx` keys are checked
/// against it by the extractor bounds. Purely syntactic (the last path segment `Ctx` with
/// exactly one type argument): a type alias hides the shape and falls back to `()`.
fn inferred_context_type(func: &ItemFn) -> TokenStream2 {
    let mut keys = func.sig.inputs.iter().skip(1).filter_map(|arg| match arg {
        FnArg::Typed(PatType { ty, .. }) => ctx_extractor_key(ty),
        FnArg::Receiver(_) => None,
    });
    let Some(first) = keys.next() else {
        return quote!(());
    };
    let slot = keys.fold(
        quote!(<#first as ::ruststream::runtime::CtxKey>::Slot),
        |joined, key| {
            quote!(<#joined as ::ruststream::runtime::JoinSlot<
                <#key as ::ruststream::runtime::CtxKey>::Slot,
            >>::Joined)
        },
    );
    quote!(<#slot as ::ruststream::runtime::FoldedContext>::Context)
}

/// The predicates binding each extractor type to `FromContext` for the handler's context `C` and
/// the state `S` it names.
fn extractor_preds(
    extractors: &[(&Pat, &Type)],
    ctx_ty: &TokenStream2,
    state: &TokenStream2,
) -> Vec<TokenStream2> {
    extractors
        .iter()
        .map(|(_, ty)| quote!(#ty: ::ruststream::runtime::FromContext<#ctx_ty, #state>))
        .collect()
}

/// The context's state of a handler that names none: whatever supplies every extractor, as one
/// `impl ..` in argument position.
fn supplying_state(extractors: &[(&Pat, &Type)], ctx_ty: &TokenStream2) -> TokenStream2 {
    let mut seen = Vec::new();
    let bounds: Vec<TokenStream2> = extractors
        .iter()
        .filter(|(_, ty)| {
            let written = quote!(#ty).to_string();
            let new = !seen.contains(&written);
            seen.push(written);
            new
        })
        .map(|(_, ty)| quote!(::ruststream::runtime::Supplies<#ty, #ctx_ty>))
        .collect();
    if bounds.is_empty() {
        return quote!(impl ::core::marker::Sized);
    }
    quote!(impl #(#bounds)+*)
}

/// Renders a predicate list as a `where` clause, or nothing when the list is empty.
fn where_clause(preds: &[TokenStream2]) -> TokenStream2 {
    if preds.is_empty() {
        return quote!();
    }
    quote!(where #(#preds),*)
}

/// The `let` bindings that resolve each extractor from the context before the body runs. A failed
/// extraction runs `reject` (a `return` settling the delivery by the rejection's
/// `HandlerOutcome`).
///
/// A `Headers<T>` parameter takes the policy-aware path instead of the generic
/// `FromContext` call, and reads the policy off the delivery context rather than off the
/// attribute: the effective materialization policy is the one the mount resolved, whether it was
/// named in `on_failure(..)` or on the builder.
fn extractor_prelude(
    extractors: &[(&Pat, &Type)],
    ctx_param: &TokenStream2,
    reject: &TokenStream2,
) -> TokenStream2 {
    let binds = extractors.iter().map(|(pat, ty)| {
        if from_headers_ty(ty).is_some() {
            return quote! {
                let #pat = {
                    // Read before the mutable borrow the extraction takes.
                    let __rs_policy = #ctx_param.decode_policy();
                    match <#ty>::extract(&mut *#ctx_param, __rs_policy) {
                        ::core::result::Result::Ok(__rs_value) => __rs_value,
                        ::core::result::Result::Err(__rs_err) => { #reject; }
                    }
                };
            };
        }
        quote! {
            // An extractor that never rejects (`Rejection = Infallible`) leaves the reject arm
            // unreachable; the arm is generated, so the lint is not the user's to act on.
            #[allow(unreachable_code)]
            let #pat = match ::ruststream::runtime::supply::<#ty, _, _>(&mut *#ctx_param)
            .await
            {
                ::core::result::Result::Ok(__rs_value) => __rs_value,
                ::core::result::Result::Err(__rs_err) => { #reject; }
            };
        }
    });
    quote!(#(#binds)*)
}

/// Renders the `on_failure(..)` clause as the builder step it expands into, or nothing when the
/// clause is absent. Only the keys named in the clause are set; the rest keep the runtime
/// defaults.
fn failure_step(args: &SubscriberArgs) -> TokenStream2 {
    let Some(failure) = &args.on_failure else {
        return quote!();
    };
    let panic = failure
        .panic
        .as_ref()
        .map(failure_policy_tokens)
        .map(|policy| quote!(.with_panic(#policy)));
    let decode = failure
        .decode
        .as_ref()
        .map(failure_policy_tokens)
        .map(|policy| quote!(.with_decode(#policy)));
    quote! {
        .apply_failures(::ruststream::runtime::FailurePolicies::default() #panic #decode)
    }
}

/// Rejects a `Headers<T>` parameter on the batch forms: a header contract is per-delivery,
/// and a batch pairs each element with its own contract through the `Message<H, P>` input
/// instead.
fn reject_batch_headers(shape: Shape, extractors: &[(&Pat, &Type)]) -> syn::Result<()> {
    if shape == Shape::Batch
        && let Some((_, ty)) = extractors
            .iter()
            .find(|(_, ty)| from_headers_ty(ty).is_some())
    {
        return Err(Error::new_spanned(
            ty,
            "headers are per-delivery: a batch pairs each element with its contract - take the \
             batch as `&[Message<H, T>]` and read `element.headers` (`Headers<..>` extraction \
             stays on the single-message forms)",
        ));
    }
    Ok(())
}

/// The expression capturing the headers schema for the unified emission: the `Headers<T>`
/// extractor's contract when one is declared, the pair input's own contract (`Message<H, P>`
/// documents `H`), else the input type's declared header contract probe.
fn headers_schema_expr(
    extractors: &[(&Pat, &Type)],
    input_static: &TokenStream2,
    pair: Option<(&Type, &Type)>,
) -> TokenStream2 {
    if let Some((headers, _)) = pair {
        return quote! {{
            #[allow(unused_imports)]
            use ::ruststream::__private::NoSchemaProbe as _;
            ::ruststream::__private::Probe::<#headers>::new().schema_json()
        }};
    }
    extractors
        .iter()
        .find_map(|(_, ty)| from_headers_ty(ty))
        .map_or_else(
            || {
                quote! {{
                    #[allow(unused_imports)]
                    use ::ruststream::__private::NoHeadersSchemaProbe as _;
                    ::ruststream::__private::Probe::<#input_static>::new().headers_schema_json()
                }}
            },
            |contract| {
                quote! {{
                    #[allow(unused_imports)]
                    use ::ruststream::__private::NoSchemaProbe as _;
                    ::ruststream::__private::Probe::<#contract>::new().schema_json()
                }}
            },
        )
}

/// The reply's `outgoing()` entry: the message type's metadata probed at the call site (schema,
/// `MessageInfo` name / description, headers contract), published to `channel`. The explicit
/// &'static str binding keeps a wrongly-typed destination expression a plain type error
/// instead of a trait-bound failure inside the metadata builder.
fn outgoing_entry(channel: &TokenStream2, message_ty: &TokenStream2) -> TokenStream2 {
    quote! {
        __rs_outgoing.push(
            ::ruststream::runtime::OutgoingMessageMetadata::new(
                { let __rs_channel: &'static str = #channel; __rs_channel },
                ::core::any::type_name::<#message_ty>(),
            )
            .with_message_name({
                #[allow(unused_imports)]
                use ::ruststream::__private::NoMessageProbe as _;
                ::ruststream::__private::Probe::<#message_ty>::new().message_name()
            })
            .with_message_description({
                #[allow(unused_imports)]
                use ::ruststream::__private::NoMessageProbe as _;
                ::ruststream::__private::Probe::<#message_ty>::new().message_description()
            })
            .with_payload_schema({
                #[allow(unused_imports)]
                use ::ruststream::__private::NoSchemaProbe as _;
                ::ruststream::__private::Probe::<#message_ty>::new().schema_json()
            })
            .with_headers_schema({
                #[allow(unused_imports)]
                use ::ruststream::__private::NoHeadersSchemaProbe as _;
                ::ruststream::__private::Probe::<#message_ty>::new().headers_schema_json()
            })
            .with_serialized({
                #[allow(unused_imports)]
                use ::ruststream::__private::NoSerializedProbe as _;
                ::ruststream::__private::Probe::<#message_ty>::new().serialized_wire()
            })
            .with_kind(::ruststream::runtime::OutgoingKind::Answer),
        );
    }
}

/// Renders one [`FailurePolicyArg`] as the matching `FailurePolicy` value.
fn failure_policy_tokens(policy: &FailurePolicyArg) -> TokenStream2 {
    match policy {
        FailurePolicyArg::FailFast => quote!(::ruststream::runtime::FailurePolicy::FailFast),
        FailurePolicyArg::Drop => quote!(::ruststream::runtime::FailurePolicy::Drop),
        FailurePolicyArg::Retry => quote!(::ruststream::runtime::FailurePolicy::Retry),
        FailurePolicyArg::RetryAfter(expr) => {
            quote!(::ruststream::runtime::FailurePolicy::RetryAfter(#expr))
        }
        FailurePolicyArg::Skip => quote!(::ruststream::runtime::FailurePolicy::Skip),
        // A shared constant / any FailurePolicy expression passes through verbatim.
        FailurePolicyArg::Value(expr) => quote!(#expr),
    }
}

/// Renders the `workers(..)` clause as the builder step it expands into, or nothing when the
/// clause is absent.
fn workers_step(args: &SubscriberArgs, handler: &Ident, shape: Shape) -> syn::Result<TokenStream2> {
    let Some(clause) = &args.workers else {
        return Ok(quote!());
    };
    let WorkersArg {
        keyword,
        count,
        by_key,
    } = clause;
    let count = workers_count(keyword, count, handler)?;
    if let Some(marker) = by_key {
        if shape == Shape::Batch {
            return Err(Error::new(
                marker.span(),
                "by_key workers order single messages per key; they do not apply to a batch \
                 handler",
            ));
        }
        if clause.dedicated() {
            return Ok(
                quote!(.apply_workers(::ruststream::runtime::Workers::threads_keyed(#count))),
            );
        }
        return Ok(quote!(.apply_workers(::ruststream::runtime::Workers::keyed(#count))));
    }
    if clause.dedicated() {
        return Ok(quote!(.apply_workers(::ruststream::runtime::Workers::threads(#count))));
    }
    Ok(quote!(.apply_workers(::ruststream::runtime::Workers::pool(#count))))
}

/// Lowers the `workers(..)` count to a `NonZeroUsize`: an integer literal is checked at
/// expansion (zero is a compile error) and lowered panic-free; any other `usize` expression -
/// a constant, a static, a function call - is not knowable here, so zero surfaces as a
/// registration-time panic naming the clause (the startup rung: the value is external input to
/// the macro).
fn workers_count(keyword: &Ident, count: &Expr, handler: &Ident) -> syn::Result<TokenStream2> {
    if let Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Int(literal),
        ..
    }) = count
    {
        if literal.base10_parse::<usize>()? == 0 {
            return Err(Error::new(
                literal.span(),
                format!("{keyword}(0) is not a policy; the minimum is 1"),
            ));
        }
        // The literal is checked above, so the None arm is unreachable; MIN keeps the
        // lowering panic-free.
        return Ok(quote! {
            match ::core::num::NonZeroUsize::new(#literal) {
                ::core::option::Option::Some(count) => count,
                ::core::option::Option::None => ::core::num::NonZeroUsize::MIN,
            }
        });
    }
    let misconfigured = format!(
        "{keyword}(..) on subscriber `{handler}` needs a non-zero count; the configured value is 0",
    );
    Ok(quote! {
        ::core::num::NonZeroUsize::new(#count).expect(#misconfigured)
    })
}

fn handler_parts<'a>(args: &SubscriberArgs, func: &'a ItemFn) -> syn::Result<HandlerParts<'a>> {
    let (pat, shape, input_ty, pair) = message_param(func)?;
    let description = doc_description(&func.attrs);
    let (source_ty, source_expr) = source_tokens(&args.source)?;
    // `start_at(<position>)` decorates the source with the core `StartAt` wrapper, so the
    // subscription is sought to the position before the first delivery. It is a builder step
    // like the rest, which is why it changes the declared builder's source type rather than the
    // definition's own.
    let (settings_source_ty, start_at_step, position_state) = match &args.start_at {
        Some(position) => {
            let position_ty = position_type(position)?;
            (
                quote!(::ruststream::StartAt<#source_ty, #position_ty>),
                quote!(.apply_start_at(#position)),
                quote!(::ruststream::runtime::Fixed),
            )
        }
        None => (source_ty, quote!(), quote!(::ruststream::runtime::Open)),
    };

    // Optional second handler parameter: the per-delivery `&mut Context`. If the user declares it,
    // bind it to their name; otherwise generate an ignored binding. Any later by-value parameter is
    // an extractor, resolved through `FromContext` before the body.
    let ctx_arg = func
        .sig
        .inputs
        .get(1)
        .filter(|arg| matches!(arg, FnArg::Typed(pt) if is_context_param(&pt.ty)));
    let ctx_param = if let Some(FnArg::Typed(PatType { pat, .. })) = ctx_arg {
        quote!(#pat)
    } else {
        quote!(_ctx)
    };
    let mut extractors = collect_extractors(func, ctx_arg.is_some())?;
    let outs = split_outs(&mut extractors)?;
    let ctx_ty = context_type(func);
    let state_ty = state_type(func);

    reject_batch_headers(shape, &extractors)?;
    let generics = Generics::of(func);
    generics.refuse_signature(input_ty, pair, &extractors, &outs)?;

    // The attribute's settings are the builder calls a user would write at the mount site, and
    // the settings state records which of them are no longer open there. `start_at` comes last:
    // it wraps the source the earlier steps left alone.
    let workers_step = workers_step(args, &func.sig.ident, shape)?;
    let failure_step = failure_step(args);
    let workers_state = state_marker(args.workers.is_some());
    let failure_state = state_marker(args.on_failure.is_some());
    let settings_chain = quote!(#workers_step #failure_step #start_at_step);
    // The batch-supply slot (`buffered(..)` / `batch(..)`) has no attribute clause of its own, so
    // it is always the mount site's to fill.
    let settings_state_ty = quote!((
        #workers_state,
        #failure_state,
        #position_state,
        ::ruststream::runtime::Open
    ));

    Ok(HandlerParts {
        vis: &func.vis,
        name: &func.sig.ident,
        generics,
        block: &func.block,
        pat,
        input_ty,
        pair,
        description,
        source_expr,
        ctx_param,
        ctx_ty,
        state_ty,
        extractors,
        outs,
        shape,
        settings_chain,
        settings_source_ty,
        settings_state_ty,
    })
}

/// The settings-state marker of one setting: fixed when the attribute named it, open otherwise.
fn state_marker(fixed: bool) -> TokenStream2 {
    if fixed {
        quote!(::ruststream::runtime::Fixed)
    } else {
        quote!(::ruststream::runtime::Open)
    }
}

/// Splits a batch publishing handler's declared return type into the reply element type and the
/// body that yields `Result<Vec<Reply>, HandlerOutcome>`. `-> Result<Vec<Reply>, HandlerOutcome>`
/// is passed through; a plain `-> Vec<Reply>` is wrapped in `Ok`. Both checks are syntactic, like
/// the single-message publish form: a type alias is not seen through.
fn batch_reply_body<'a>(
    func: &'a ItemFn,
    block: &syn::Block,
) -> syn::Result<(&'a Type, TokenStream2)> {
    let declared_ty = match &func.sig.output {
        ReturnType::Type(_, ty) => &**ty,
        ReturnType::Default => {
            return Err(Error::new_spanned(
                &func.sig,
                "a batch publishing handler must return the replies: Vec<Reply>, or \
                 Result<Vec<Reply>, HandlerOutcome>",
            ));
        }
    };
    if let Some(ok_ty) = parse::publish_result_reply(declared_ty) {
        if let Some(elem) = outcomes_element(ok_ty) {
            // The body's type is pinned to the declared one first: the conversion has several
            // impls, so the tail of the body cannot infer through it alone.
            return Ok((
                elem,
                quote! {{
                    let __rs_replies: #declared_ty = (async move #block).await;
                    __rs_replies.map(::core::convert::Into::into)
                }},
            ));
        }
        let Some(elem) = vec_element(ok_ty) else {
            return Err(Error::new_spanned(
                ok_ty,
                "a batch publishing handler replies with a Vec: Result<Vec<Reply>, HandlerOutcome>",
            ));
        };
        Ok((elem, quote!((async move #block).await)))
    } else if let Some(elem) = outcomes_element(declared_ty) {
        Ok((
            elem,
            quote! {{
                let __rs_replies: #declared_ty = (async move #block).await;
                ::core::result::Result::Ok(::core::convert::Into::into(__rs_replies))
            }},
        ))
    } else {
        let Some(elem) = vec_element(declared_ty) else {
            return Err(Error::new_spanned(
                declared_ty,
                "a batch publishing handler returns the replies: Vec<Reply>, or \
                 Result<Vec<Reply>, HandlerOutcome>",
            ));
        };
        Ok((
            elem,
            quote!(::core::result::Result::Ok((async move #block).await)),
        ))
    }
}

/// Resolves a publishing handler's reply type and call body from its return type.
/// `-> Result<Reply, HandlerOutcome>` lets the handler skip the publish: `Err(result)` is
/// returned to the dispatcher as-is. A plain `-> Reply` is wrapped in `Ok` here. The check
/// is syntactic, so a type alias hiding the `Result` is treated as a plain reply type.
fn publishing_reply<'a>(
    func: &'a ItemFn,
    block: &syn::Block,
) -> syn::Result<(&'a Type, TokenStream2)> {
    let declared_ty = match &func.sig.output {
        ReturnType::Type(_, ty) => &**ty,
        ReturnType::Default => {
            return Err(Error::new_spanned(
                &func.sig,
                "a publishing handler must return the reply value",
            ));
        }
    };
    Ok(parse::publish_result_reply(declared_ty).map_or_else(
        || {
            (
                declared_ty,
                quote!(::core::result::Result::Ok((async move #block).await)),
            )
        },
        |reply_ty| (reply_ty, quote!((async move #block).await)),
    ))
}

#[cfg(test)]
mod tests {
    use proc_macro2::Span;
    use syn::parse_quote;

    use super::*;

    fn refusal<T>(result: syn::Result<T>) -> String {
        result.err().expect("this handler is refused").to_string()
    }

    #[test]
    fn keyed_workers_do_not_apply_to_a_batch() {
        let args: SubscriberArgs =
            syn::parse2(quote!("orders", workers(4, by_key))).expect("the arguments parse");
        let handler = Ident::new("on_orders", Span::call_site());

        assert_eq!(
            refusal(workers_step(&args, &handler, Shape::Batch)),
            "by_key workers order single messages per key; they do not apply to a batch handler"
        );
    }

    #[test]
    fn a_publishing_handler_returns_its_reply() {
        let silent: ItemFn = parse_quote!(
            async fn on_order(order: &Order) {}
        );

        assert_eq!(
            refusal(publishing_reply(&silent, &silent.block)),
            "a publishing handler must return the reply value"
        );
    }

    #[test]
    fn a_batch_publishing_handler_returns_a_vec_of_replies() {
        let silent: ItemFn = parse_quote!(
            async fn on_orders(orders: &[Order]) {}
        );
        let one: ItemFn = parse_quote!(
            async fn on_orders(orders: &[Order]) -> Result<Receipt, HandlerOutcome> {}
        );

        assert_eq!(
            refusal(batch_reply_body(&silent, &silent.block)),
            "a batch publishing handler must return the replies: Vec<Reply>, or \
             Result<Vec<Reply>, HandlerOutcome>"
        );
        assert_eq!(
            refusal(batch_reply_body(&one, &one.block)),
            "a batch publishing handler replies with a Vec: Result<Vec<Reply>, HandlerOutcome>"
        );
    }

    #[test]
    fn a_batch_publishing_handler_of_a_build_without_alloc_returns_outcomes_of_replies() {
        let plain: ItemFn = parse_quote!(
            async fn on_orders(orders: &[Order]) -> Outcomes<Receipt, 3> {}
        );
        let fallible: ItemFn = parse_quote!(
            async fn on_orders(orders: &[Order]) -> Result<Outcomes<Receipt, 3>, HandlerOutcome> {}
        );

        for func in [&plain, &fallible] {
            let (elem, body) = batch_reply_body(func, &func.block).expect("a batch of replies");
            assert_eq!(quote!(#elem).to_string(), "Receipt");
            assert!(
                body.to_string().contains("Into :: into"),
                "the replies convert to the runtime's storage: {body}"
            );
        }
    }

    #[test]
    fn the_drop_and_retry_policies_name_their_runtime_policy() {
        assert_eq!(
            failure_policy_tokens(&FailurePolicyArg::Drop).to_string(),
            quote!(::ruststream::runtime::FailurePolicy::Drop).to_string()
        );
        assert_eq!(
            failure_policy_tokens(&FailurePolicyArg::Retry).to_string(),
            quote!(::ruststream::runtime::FailurePolicy::Retry).to_string()
        );
    }
}
