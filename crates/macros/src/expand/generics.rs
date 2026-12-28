//! The handler's own type and const parameters: how the emitted items declare and name them, and
//! the signature positions that refuse them.

use proc_macro2::{Span, TokenStream as TokenStream2, TokenTree};
use quote::{ToTokens, quote};
use syn::visit::{self, Visit};
use syn::{
    Error, GenericParam, Ident, ItemFn, Lifetime, Macro, Pat, Path, ReturnType, Type,
    TypeReference, Visibility, WherePredicate, parse_quote,
};

use super::params::{OutParam, from_headers_ty, out_param_args};
use super::where_clause;

/// The signature position a parameter may not stand in.
#[derive(Clone, Copy)]
pub(super) enum Position {
    Input,
    Headers,
    Reply,
    SlotMarker,
    MessageSet,
}

impl Position {
    /// What the message calls the position, why a parameter cannot stand there, and what to
    /// name instead.
    const fn describe(self) -> (&'static str, &'static str, &'static str) {
        const SCHEMA: &str = "the AsyncAPI document reads the schema of this type where the \
            handler is declared, and a parameter has none there";
        match self {
            Self::Input => ("the message input", SCHEMA, "type"),
            Self::Headers => ("the typed headers", SCHEMA, "type"),
            Self::Reply => ("the reply type", SCHEMA, "type"),
            Self::MessageSet => ("the message set of an `Out`", SCHEMA, "type"),
            Self::SlotMarker => (
                "the slot marker of an `Out`",
                "the marker is a unit type the handler and the mount site both name as a value, \
                 so it takes no parameter",
                "marker",
            ),
        }
    }
}

/// The type and const parameters of one handler, as written, with the `where` predicates that are
/// theirs. Empty for a handler without such a parameter, which then expands as if this module did
/// not exist.
pub(super) struct Generics<'a> {
    params: Vec<&'a GenericParam>,
    predicates: Vec<&'a WherePredicate>,
    /// The declared return type names one of the parameters and borrows nothing.
    return_is_generic: bool,
}

impl<'a> Generics<'a> {
    pub(super) fn of(func: &'a ItemFn) -> Self {
        let params: Vec<&GenericParam> = func
            .sig
            .generics
            .params
            .iter()
            .filter(|param| !matches!(param, GenericParam::Lifetime(_)))
            .collect();
        // Without such a parameter the `where` clause stays dropped, as it always was.
        let predicates = match &func.sig.generics.where_clause {
            Some(clause) if !params.is_empty() => clause
                .predicates
                .iter()
                .filter(|predicate| !matches!(predicate, WherePredicate::Lifetime(_)))
                .collect(),
            _ => Vec::new(),
        };
        // A type that borrows cannot be compared as a type, so it stays with the method.
        let return_is_generic = match &func.sig.output {
            ReturnType::Type(_, ty) => names_param(&params, ty) && !borrows(ty),
            ReturnType::Default => false,
        };
        Self {
            params,
            predicates,
            return_is_generic,
        }
    }

    /// Whether the handler declares no type or const parameter.
    pub(super) const fn is_empty(&self) -> bool {
        self.params.is_empty()
    }

    /// Whether the body's return value is converted by a function generic over its type, which
    /// asks `'static` of the type parameters.
    pub(super) const fn return_is_generic(&self) -> bool {
        self.return_is_generic
    }

    /// The parameters as an item declares them: bounds kept, defaults left out (an `impl` takes
    /// none).
    pub(super) fn declarations(&self) -> Vec<TokenStream2> {
        self.params
            .iter()
            .map(|&param| {
                let mut param = param.clone();
                match &mut param {
                    GenericParam::Type(ty) => {
                        ty.default = None;
                        if self.return_is_generic && !ty.bounds.is_empty() {
                            ty.bounds.push(parse_quote!('static));
                        }
                    }
                    GenericParam::Const(value) => value.default = None,
                    GenericParam::Lifetime(_) => {}
                }
                param.into_token_stream()
            })
            .collect()
    }

    /// The predicates every emitted item repeats.
    pub(super) fn predicates(&self) -> Vec<TokenStream2> {
        // A mounted handler is `'static` already; this states it where the conversion needs it.
        // A parameter with bounds of its own takes it beside them, in `declarations`: clippy
        // refuses bounds split between the two places.
        let outlive = self
            .params
            .iter()
            .filter(|_| self.return_is_generic)
            .filter_map(|param| match param {
                GenericParam::Type(ty) if ty.bounds.is_empty() => {
                    let ident = &ty.ident;
                    Some(quote!(#ident: 'static))
                }
                _ => None,
            });
        self.predicates
            .iter()
            .copied()
            .map(ToTokens::to_token_stream)
            .chain(outlive)
            .collect()
    }

    /// The handler's marker type as an emitted item names it: `name` or `name<P, N>`.
    pub(super) fn self_ty(&self, name: &Ident) -> TokenStream2 {
        if self.params.is_empty() {
            return quote!(#name);
        }
        let names = self.names();
        quote!(#name<#(#names),*>)
    }

    /// The `<..>` of an `impl` or `fn` that has no parameters of its own, or nothing.
    pub(super) fn list(&self) -> TokenStream2 {
        if self.params.is_empty() {
            return quote!();
        }
        let declarations = self.declarations();
        quote!(<#(#declarations),*>)
    }

    /// The marker struct: empty, or holding its type parameters in a phantom.
    pub(super) fn marker_struct(&self, vis: &Visibility, name: &Ident) -> TokenStream2 {
        if self.params.is_empty() {
            return quote!(#vis struct #name {});
        }
        let list = self.list();
        let bounds = where_clause(&self.predicates());
        // A const parameter needs no field to be used.
        let types = self.params.iter().filter_map(|param| match param {
            GenericParam::Type(ty) => Some(&ty.ident),
            _ => None,
        });
        quote! {
            #vis struct #name #list #bounds {
                _params: ::core::marker::PhantomData<(#(fn(*const #types),)*)>,
            }
        }
    }

    /// Refuses the signature when a parameter stands in a type the attribute reads where the
    /// handler is declared. The reply type is checked with the reply clause, which resolves it.
    ///
    /// # Errors
    ///
    /// Spanned on the first occurrence of a parameter, naming it and the position.
    pub(super) fn refuse_signature(
        &self,
        input_ty: &Type,
        pair: Option<(&Type, &Type)>,
        extractors: &[(&Pat, &Type)],
        outs: &[OutParam<'_>],
    ) -> syn::Result<()> {
        if let Some((headers, payload)) = pair {
            self.refuse(Position::Headers, headers)?;
            self.refuse(Position::Input, payload)?;
        } else {
            self.refuse(Position::Input, input_ty)?;
        }
        for (_, ty) in extractors {
            if let Some(contract) = from_headers_ty(ty) {
                self.refuse(Position::Headers, contract)?;
            }
        }
        for out in outs {
            let args = out_param_args(out.ty).unwrap_or_default();
            if let Some(marker) = args.get(1) {
                self.refuse(Position::SlotMarker, marker)?;
            }
            if let Some(set) = args.get(2) {
                self.refuse(Position::MessageSet, set)?;
            }
        }
        Ok(())
    }

    /// Refuses `ty` when one of the parameters stands in it.
    ///
    /// # Errors
    ///
    /// Spanned on the first occurrence of a parameter, naming it and the position.
    pub(super) fn refuse(&self, position: Position, ty: &Type) -> syn::Result<()> {
        if self.params.is_empty() {
            return Ok(());
        }
        let mut search = Search {
            params: &self.params,
            found: None,
        };
        search.visit_type(ty);
        let Some((at, param)) = search.found else {
            return Ok(());
        };
        let (kind, name) = match param {
            GenericParam::Const(value) => ("const", &value.ident),
            GenericParam::Type(ty) => ("type", &ty.ident),
            GenericParam::Lifetime(_) => return Ok(()),
        };
        let (position, reason, noun) = position.describe();
        Err(Error::new(
            at,
            format!(
                "the {kind} parameter `{name}` stands in {position}: {reason}. Name a concrete \
                 {noun} here; a parameter may stand in `State`, `Ctx`, an extractor of your own \
                 and the bounds of an `Out`",
            ),
        ))
    }

    fn names(&self) -> Vec<&Ident> {
        self.params
            .iter()
            .filter_map(|param| name_of(param))
            .collect()
    }
}

fn name_of(param: &GenericParam) -> Option<&Ident> {
    match param {
        GenericParam::Type(ty) => Some(&ty.ident),
        GenericParam::Const(value) => Some(&value.ident),
        GenericParam::Lifetime(_) => None,
    }
}

/// The first path that starts at one of the parameters: `P`, `P::Event`, `Frame<N>`, `[u8; N]`,
/// and never `orders::P` or `::P`. A macro's tokens are opaque, so there any identifier equal to a
/// parameter counts: what it expands to is unknown, and passing it would lose the schema silently.
struct Search<'s, 'a> {
    params: &'s [&'a GenericParam],
    found: Option<(Span, &'a GenericParam)>,
}

impl Search<'_, '_> {
    fn search_tokens(&mut self, tokens: TokenStream2) {
        for token in tokens {
            match token {
                TokenTree::Ident(ident) if self.found.is_none() => {
                    if let Some(&param) = self
                        .params
                        .iter()
                        .find(|&&param| name_of(param) == Some(&ident))
                    {
                        self.found = Some((ident.span(), param));
                    }
                }
                TokenTree::Group(group) => self.search_tokens(group.stream()),
                _ => {}
            }
        }
    }
}

impl<'ast> Visit<'ast> for Search<'_, '_> {
    fn visit_macro(&mut self, mac: &'ast Macro) {
        visit::visit_macro(self, mac);
        self.search_tokens(mac.tokens.clone());
    }

    fn visit_path(&mut self, path: &'ast Path) {
        if self.found.is_none()
            && path.leading_colon.is_none()
            && let Some(first) = path.segments.first()
            && let Some(&param) = self
                .params
                .iter()
                .find(|&&param| name_of(param) == Some(&first.ident))
        {
            self.found = Some((first.ident.span(), param));
        }
        visit::visit_path(self, path);
    }
}

/// Whether `ty` names one of `params`.
fn names_param(params: &[&GenericParam], ty: &Type) -> bool {
    let mut search = Search {
        params,
        found: None,
    };
    search.visit_type(ty);
    search.found.is_some()
}

/// Whether `ty` is written with a lifetime other than `'static`: a named one, `'_`, or an elided
/// `&`.
fn borrows(ty: &Type) -> bool {
    let mut borrows = Borrows(false);
    borrows.visit_type(ty);
    borrows.0
}

struct Borrows(bool);

impl<'ast> Visit<'ast> for Borrows {
    fn visit_lifetime(&mut self, lifetime: &'ast Lifetime) {
        self.0 |= lifetime.ident != "static";
    }

    fn visit_type_reference(&mut self, reference: &'ast TypeReference) {
        self.0 |= reference.lifetime.is_none();
        visit::visit_type_reference(self, reference);
    }
}

#[cfg(test)]
mod tests {
    use syn::parse_quote;

    use super::super::{handler_parts, unified};
    use super::*;
    use crate::parse::SubscriberArgs;

    fn expanded(args: TokenStream2, func: &ItemFn) -> syn::Result<String> {
        let args: SubscriberArgs = syn::parse2(args)?;
        let parts = handler_parts(&args, func)?;
        unified::expand(&args, &parts, func).map(|tokens| tokens.to_string())
    }

    fn refusal(args: TokenStream2, func: &ItemFn) -> String {
        expanded(args, func)
            .expect_err("this handler is refused")
            .to_string()
    }

    fn message(kind: &str, name: &str, position: &str) -> String {
        format!(
            "the {kind} parameter `{name}` stands in {position}: the AsyncAPI document reads the \
             schema of this type where the handler is declared, and a parameter has none there. \
             Name a concrete type here; a parameter may stand in `State`, `Ctx`, an extractor of \
             your own and the bounds of an `Out`"
        )
    }

    #[test]
    fn a_parameter_is_refused_in_the_message_input() {
        let plain: ItemFn = parse_quote!(
            async fn on<P>(event: &P) {}
        );
        let projected: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &P::Event) {}
        );
        let argument: ItemFn = parse_quote!(
            async fn on<const N: usize>(frame: &Frame<N>) {}
        );
        let array: ItemFn = parse_quote!(
            async fn on<const N: usize>(frame: &[u32; N]) {}
        );
        let batch: ItemFn = parse_quote!(
            async fn on<P>(events: &[Event<P>]) {}
        );
        let pair: ItemFn = parse_quote!(
            async fn on<P>(event: &Message<Meta, P>) {}
        );
        let qualified: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &<P as Ports>::Event) {}
        );

        for (func, kind, name) in [
            (&plain, "type", "P"),
            (&projected, "type", "P"),
            (&argument, "const", "N"),
            (&array, "const", "N"),
            (&batch, "type", "P"),
            (&pair, "type", "P"),
            (&qualified, "type", "P"),
        ] {
            assert_eq!(
                refusal(quote!("in"), func),
                message(kind, name, "the message input")
            );
        }
    }

    #[test]
    fn a_parameter_is_refused_inside_a_type_macro() {
        let plain: ItemFn = parse_quote!(
            async fn on<P>(event: &my_type!(P)) {}
        );
        let nested: ItemFn = parse_quote!(
            async fn on<P>(event: &my_type!(Event, [(P, u8); 2])) {}
        );
        let length: ItemFn = parse_quote!(
            async fn on<const N: usize>(frame: &my_type!({ N })) {}
        );

        for (func, kind, name) in [
            (&plain, "type", "P"),
            (&nested, "type", "P"),
            (&length, "const", "N"),
        ] {
            assert_eq!(
                refusal(quote!("in"), func),
                message(kind, name, "the message input")
            );
        }
    }

    #[test]
    fn a_parameter_is_refused_in_the_typed_headers() {
        let extractor: ItemFn = parse_quote!(
            async fn on<P>(event: &Event, Headers(meta): Headers<Meta<P>>) {}
        );
        let pair: ItemFn = parse_quote!(
            async fn on<P>(event: &Message<P, Event>) {}
        );

        for func in [&extractor, &pair] {
            assert_eq!(
                refusal(quote!("in"), func),
                message("type", "P", "the typed headers")
            );
        }
    }

    #[test]
    fn a_parameter_is_refused_in_the_reply_type() {
        let single: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> P::Reply {}
        );
        let fallible: ItemFn = parse_quote!(
            async fn on<P>(event: &Event) -> Result<Answer<P>, HandlerOutcome> {}
        );
        let batch: ItemFn = parse_quote!(
            async fn on<P>(events: &[Event]) -> Vec<P> {}
        );

        for func in [&single, &fallible, &batch] {
            assert_eq!(
                refusal(quote!("in", reply("out")), func),
                message("type", "P", "the reply type")
            );
        }
    }

    #[test]
    fn a_parameter_is_refused_in_the_slot_marker() {
        let slot: ItemFn = parse_quote!(
            async fn on<P>(event: &Event, Out(out): Out<impl Publisher, Sent<P>>) {}
        );

        assert_eq!(
            refusal(quote!("in"), &slot),
            "the type parameter `P` stands in the slot marker of an `Out`: the marker is a unit \
             type the handler and the mount site both name as a value, so it takes no parameter. \
             Name a concrete marker here; a parameter may stand in `State`, `Ctx`, an extractor \
             of your own and the bounds of an `Out`"
        );
    }

    #[test]
    fn a_parameter_is_refused_in_the_message_set_of_an_out() {
        let list: ItemFn = parse_quote!(
            async fn on<P: Ports>(
                event: &Event,
                Out(out): Out<impl Publisher, Sent, (Note, P::Note)>,
            ) {
            }
        );
        let set: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event, Out(out): Out<impl Publisher, Sent, P::Note>) {}
        );

        for func in [&list, &set] {
            assert_eq!(
                refusal(quote!("in"), func),
                message("type", "P", "the message set of an `Out`")
            );
        }
    }

    #[test]
    fn a_parameter_stands_next_to_each_refused_position() {
        let accepted: [(TokenStream2, ItemFn); 6] = [
            (
                quote!("in"),
                parse_quote!(
                    async fn on<P: Ports>(event: &Event, State(s): State<Split<P>>) {}
                ),
            ),
            (
                quote!("in"),
                parse_quote!(
                    async fn on<P>(event: &orders::P, Ctx(key): Ctx<P>) {}
                ),
            ),
            (
                quote!("in"),
                parse_quote!(
                    async fn on<P>(event: &::P, Headers(meta): Headers<Meta>) {}
                ),
            ),
            (
                quote!("in"),
                parse_quote!(
                    async fn on<P: Ports>(
                        event: &Event,
                        Out(out): Out<impl Publisher<Options = P::Options>, Sent, Note>,
                    ) {
                    }
                ),
            ),
            (
                quote!("in"),
                parse_quote!(
                    async fn on<P: Ports>(event: &Event) -> Result<(), P::Error> {}
                ),
            ),
            (
                quote!("in", reply(P::DEST), workers(N)),
                parse_quote!(
                    async fn on<P: Ports, const N: usize>(event: &Event) -> Receipt {}
                ),
            ),
        ];

        for (args, func) in &accepted {
            assert!(expanded(args.clone(), func).is_ok(), "{}", quote!(#func));
        }
    }

    // rustfmt would add a comma inside the quoted `where` clause.
    #[test]
    #[rustfmt::skip]
    fn the_parameters_keep_their_bounds_and_lifetimes_are_dropped() {
        let func: ItemFn = parse_quote!(
            async fn on<'a, 'b, P: Ports + 'static = u8, const N: usize>(event: &Event)
            where
                'a: 'b,
                P::Storage: Describe,
            {
            }
        );
        let generics = Generics::of(&func);
        let name: Ident = parse_quote!(on);
        let declared = generics.declarations();
        let predicates = generics.predicates();

        assert_eq!(
            quote!(#(#declared),*).to_string(),
            quote!(P: Ports + 'static, const N: usize).to_string()
        );
        assert_eq!(
            quote!(#(#predicates),*).to_string(),
            quote!(P::Storage: Describe).to_string()
        );
        assert_eq!(
            generics.self_ty(&name).to_string(),
            quote!(on<P, N>).to_string()
        );
        assert_eq!(
            generics
                .marker_struct(&Visibility::Inherited, &name)
                .to_string(),
            quote!(
                struct on<P: Ports + 'static, const N: usize>
                where
                    P::Storage: Describe
                {
                    _params: ::core::marker::PhantomData<(fn(*const P),)>,
                }
            )
            .to_string()
        );
    }

    #[test]
    fn a_handler_without_parameters_has_nothing_to_add() {
        let func: ItemFn = parse_quote!(
            async fn on<'a>(event: &Event)
            where
                Event: Send,
            {
            }
        );
        let generics = Generics::of(&func);
        let name: Ident = parse_quote!(on);

        assert!(generics.declarations().is_empty());
        assert!(generics.predicates().is_empty());
        assert_eq!(generics.self_ty(&name).to_string(), "on");
        assert!(generics.list().is_empty());
        assert_eq!(
            generics
                .marker_struct(&Visibility::Inherited, &name)
                .to_string(),
            quote!(
                struct on {}
            )
            .to_string()
        );
    }

    /// Whether the expansion converts through the generic function, and the parameters and
    /// predicates its items declare.
    fn conversion(func: &ItemFn) -> (bool, String, String) {
        let tokens = expanded(quote!("in"), func).expect("this handler expands");
        let generics = Generics::of(func);
        let declarations = generics.declarations();
        let predicates = generics.predicates();
        (
            tokens.contains("generic_outcome"),
            quote!(#(#declarations),*).to_string(),
            quote!(#(#predicates),*).to_string(),
        )
    }

    #[test]
    fn a_return_type_naming_a_parameter_converts_through_the_generic_function() {
        let func: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> Result<(), P::Error> {
                Ok(())
            }
        );

        assert_eq!(
            conversion(&func),
            (true, quote!(P: Ports + 'static).to_string(), String::new())
        );
    }

    #[test]
    fn a_parameter_without_inline_bounds_takes_static_in_the_where_clause() {
        let func: ItemFn = parse_quote!(
            async fn on<P>(event: &Event) -> Result<(), P::Error>
            where
                P: Ports,
            {
                Ok(())
            }
        );

        assert_eq!(
            conversion(&func),
            (
                true,
                quote!(P).to_string(),
                quote!(P: Ports, P: 'static).to_string()
            )
        );
    }

    #[test]
    fn a_return_type_with_a_lifetime_keeps_the_method_conversion() {
        let named: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> Result<(), Refused<'_, P>> {
                Ok(())
            }
        );
        let elided: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> Result<(), (&str, P::Error)> {
                Ok(())
            }
        );

        for func in [named, elided] {
            let declared = quote!(P: Ports).to_string();
            assert_eq!(conversion(&func), (false, declared, String::new()));
        }
    }

    #[test]
    fn a_static_lifetime_in_the_return_type_converts_through_the_generic_function() {
        let named: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> Result<(), P::Error<'static>> {
                Ok(())
            }
        );
        let reference: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> Result<(), (&'static str, P::Error)> {
                Ok(())
            }
        );

        for func in [named, reference] {
            let declared = quote!(P: Ports + 'static).to_string();
            assert_eq!(conversion(&func), (true, declared, String::new()));
        }
    }

    #[test]
    fn a_return_type_naming_no_parameter_keeps_the_method_conversion() {
        let func: ItemFn = parse_quote!(
            async fn on<P: Ports>(event: &Event) -> Result<(), HandlerOutcome> {
                Ok(())
            }
        );

        let declared = quote!(P: Ports).to_string();
        assert_eq!(conversion(&func), (false, declared, String::new()));
    }
}
