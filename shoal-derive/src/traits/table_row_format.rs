//! Generate the TableRowFormat trait implementation for archived types

use quote::{format_ident, quote, quote_spanned};
use syn::spanned::Spanned;
use syn::Ident;

/// Build the text a row shows for one of its fields ([F186](../../../docs/src/features/typed-grid-values.md))
///
/// Whether two values are the same is asked by `HeldProbe`, as a write held to one asks it, so a `NaN` is shown as itself.
/// It is written at the field's type, so that one without `serde::Serialize` is reported there.
///
/// # Arguments
///
/// * `ident` - The field's name
/// * `ty` - Its type
fn shown(ident: &syn::Ident, ty: &syn::Type) -> proc_macro2::TokenStream {
    quote_spanned! {ty.span()=>
        ::shoal::shared::queries::parser::shown_value::<#ty>(&self.#ident, |one, other| {
            #[allow(unused_imports)]
            use ::shoal::shared::queries::{SameByEquality as _, SameInside as _};
            (&::shoal::shared::queries::HeldProbe::<#ty>::new()).is_same(one, other)
        })
    }
}

/// Extend a token stream with a TableRowFormat implementation for the archived type
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the type we are extending
/// * `all_fields` - All fields in the struct (ident, type)
pub fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    all_fields: &[(syn::Ident, syn::Type)],
) {
    // Build the archived type name
    let archived_name = format_ident!("Archived{}", name);

    // Build field name strings for headers()
    let field_name_strs: Vec<_> = all_fields
        .iter()
        .map(|(ident, _)| ident.to_string())
        .collect();

    // Build row_values() expressions - each field as text that reads back as its value
    let row_value_exprs: Vec<_> = all_fields.iter().map(|(ident, ty)| shown(ident, ty)).collect();

    // the same for one field by its name, which formats nothing else of the row
    let named_value_arms: Vec<_> = all_fields
        .iter()
        .map(|(ident, ty)| {
            let name = ident.to_string();
            let value = shown(ident, ty);
            quote! {
                #name => Some(#value)
            }
        })
        .collect();

    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::shared::traits::TableRowFormat for #archived_name {
            fn headers() -> Vec<&'static str> {
                vec![#(#field_name_strs),*]
            }

            fn row_values(&self) -> Vec<String> {
                vec![#(#row_value_exprs),*]
            }

            fn values_of(&self, names: &[&str]) -> Vec<String> {
                names
                    .iter()
                    .filter_map(|name| match *name {
                        #(#named_value_arms,)*
                        _ => None,
                    })
                    .collect()
            }
        }
    });
}
