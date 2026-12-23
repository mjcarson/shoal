//! Generate the struct a conditional write holds a row's fields to, and what judges a row by it
//! ([F174](../../../docs/src/features/conditions-on-any-field.md))

use quote::{format_ident, quote, quote_spanned};
use syn::spanned::Spanned;
use syn::Ident;

/// Extend a token stream with a `{Row}Held` struct definition: every field of the row, each with the one value it has
/// to hold or nothing where the condition does not name it
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the type we are extending
/// * `all_fields` - Every field of the row (ident, type)
pub fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    all_fields: &[(syn::Ident, syn::Type)],
) {
    let held_name = format_ident!("{}Held", name);
    // a field that may hold nothing is held to that by `Some(None)`, so it is told from one that is not named
    let fields = all_fields.iter().map(|(ident, ty)| {
        let doc_string =
            format!("The value {ident} has to hold, or nothing to leave it out of the condition");
        quote! {
            #[doc = #doc_string]
            pub #ident: Option<#ty>
        }
    });
    let struct_doc = format!(
        "What a conditional write of a `{name}` expects its row to hold, in any of its fields: `if_holds` takes it, \
         and one that names no field is met by any row"
    );
    stream.extend(quote! {
        #[doc = #struct_doc]
        #[derive(Debug, Clone, Default, ::shoal::rkyv::Archive, ::shoal::rkyv::Serialize, ::shoal::rkyv::Deserialize)]
        pub struct #held_name {
            #(#fields),*
        }

        #[automatically_derived]
        impl ::shoal::shared::traits::RkyvSupport for #held_name {}
    });
}

/// Build each field's check of a row, for `is_held`
///
/// Each is by the field's own type's equality, which it therefore has to have, and an error for one that has none is
/// at that field.
///
/// # Arguments
///
/// * `all_fields` - Every field of the row (ident, type)
pub fn checks(all_fields: &[(syn::Ident, syn::Type)]) -> Vec<proc_macro2::TokenStream> {
    all_fields
        .iter()
        .map(|(ident, ty)| {
            quote_spanned! {ty.span()=>
                if held.#ident.as_ref().is_some_and(|expected: &#ty| *expected != row.#ident) {
                    return false;
                }
            }
        })
        .collect()
}

/// Build each field's check of an archived row, for `is_held_archived`
///
/// A field named is read out of the archive and compared as `is_held` compares it, so both judge a row alike and an
/// archived type needs no equality with its own. A field that cannot be read is not what was expected.
///
/// # Arguments
///
/// * `all_fields` - Every field of the row (ident, type)
pub fn archived_checks(all_fields: &[(syn::Ident, syn::Type)]) -> Vec<proc_macro2::TokenStream> {
    all_fields
        .iter()
        .map(|(ident, ty)| {
            quote_spanned! {ty.span()=>
                if let Some(expected) = &held.#ident {
                    let found = ::shoal::rkyv::deserialize::<#ty, ::shoal::rkyv::rancor::Error>(&row.#ident);
                    if !found.is_ok_and(|found| found == *expected) {
                        return false;
                    }
                }
            }
        })
        .collect()
}
