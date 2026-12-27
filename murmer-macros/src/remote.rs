//! `#[murmer::remote]`: turns a description of an actor's handlers into a type that
//! calls them by name.

use proc_macro2::TokenStream;
use quote::quote;
use syn::ext::IdentExt;
use syn::{Error, FnArg, Ident, ItemTrait, Pat, Result, ReturnType, TraitItem, TraitItemFn};

pub fn expand(attr: TokenStream, item: ItemTrait) -> Result<TokenStream> {
    if !attr.is_empty() {
        return Err(Error::new_spanned(
            attr,
            "#[murmer::remote] takes no arguments",
        ));
    }
    if !item.generics.params.is_empty() || !item.supertraits.is_empty() {
        return Err(Error::new_spanned(
            &item.ident,
            "a #[murmer::remote] trait can't have generics or supertraits",
        ));
    }

    let mut calls = Vec::new();
    for member in item.items {
        let TraitItem::Fn(handler) = member else {
            return Err(Error::new_spanned(
                member,
                "a #[murmer::remote] trait can only have handlers in it",
            ));
        };
        calls.push(expand_handler(handler)?);
    }

    let (attrs, vis, name) = (item.attrs, item.vis, item.ident);
    Ok(quote! {
        #(#attrs)*
        #[derive(Clone)]
        #vis struct #name(::murmer::UntypedEndpoint);

        impl ::core::convert::From<::murmer::UntypedEndpoint> for #name {
            fn from(endpoint: ::murmer::UntypedEndpoint) -> Self {
                Self(endpoint)
            }
        }

        // The actor has these handlers, whether this program calls them or not.
        #[allow(dead_code)]
        impl #name {
            #(#calls)*
        }
    })
}

fn expand_handler(handler: TraitItemFn) -> Result<TokenStream> {
    let mut sig = handler.sig;
    let refuse = |what: &dyn quote::ToTokens, why| Err(Error::new_spanned(what, why));
    if let Some(body) = &handler.default {
        return refuse(body, "the actor has the body, so end this with a `;`");
    }
    if let Some(keyword) = &sig.asyncness {
        return refuse(keyword, "leave out `async`, every call is async already");
    }
    if !sig.generics.params.is_empty() {
        return refuse(&sig.generics, "a handler can't be generic");
    }

    let mut params: Vec<Ident> = Vec::new();
    for param in &sig.inputs {
        match param {
            FnArg::Receiver(_) => {
                return refuse(param, "leave out `self`, only list the arguments to send");
            }
            FnArg::Typed(typed) => match &*typed.pat {
                Pat::Ident(pat) if pat.by_ref.is_none() && pat.subpat.is_none() => {
                    params.push(pat.ident.clone());
                }
                pat => return refuse(pat, "expected a parameter name"),
            },
        }
    }

    let returned = match &sig.output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, ty) => quote!(#ty),
    };
    sig.asyncness = Some(Default::default());
    sig.inputs.insert(0, syn::parse_quote!(&self));
    sig.output = syn::parse_quote! {
        -> ::core::result::Result<#returned, ::murmer::SendError>
    };

    let attrs = handler.attrs;
    let name = sig.ident.unraw().to_string();
    let count = params.len() as u32;
    let names = params.iter().map(|param| param.unraw().to_string());
    Ok(quote! {
        #(#attrs)*
        pub #sig {
            #[allow(unused_imports)]
            use ::murmer::untyped::{DecodeResult as _, DecodeValue as _};
            let __args = ::murmer::untyped::Args::new(#count)#(.with(#names, &#params))*;
            let __reply = __args.send(&self.0, #name).await;
            (&::murmer::untyped::Expected::<#returned>::new()).decode(__reply)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(source: &str) -> String {
        let item = syn::parse_str(source).unwrap();
        expand(TokenStream::new(), item).unwrap_err().to_string()
    }

    #[test]
    fn mistakes_have_clear_errors() {
        for (source, expected) in [
            ("trait T { fn f(&self); }", "leave out `self`"),
            ("trait T { async fn f(); }", "leave out `async`"),
            ("trait T { fn f() {} }", "end this with a `;`"),
            ("trait T { fn f<A>(a: A); }", "can't be generic"),
            ("trait T { fn f((a, b): (u8, u8)); }", "a parameter name"),
            ("trait T { type A; }", "can only have handlers"),
            ("trait T<A> { fn f(a: A); }", "can't have generics"),
            ("trait T: Clone { fn f(); }", "can't have generics"),
        ] {
            let error = error(source);
            assert!(error.contains(expected), "{source}: {error}");
        }
        let item = syn::parse_str("trait T { fn f(); }").unwrap();
        assert!(expand(quote!(name = "t"), item).is_err());
    }
}
