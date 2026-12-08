//! Generate the KeyNaming implementation of a table that declares no order
//! ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
//!
//! A table that declares no order identifies a partition by its whole key's 64-bit hash, so two keys can share
//! one. Every query of it names its key beside its identity by each partition field's `OrderedKey` encoding in
//! declaration order, written alike from the key's values, from its row and from its row where it lies archived.
//! A declared table's implementation is its order encoding's, emitted with its declaration (`order.rs`).

use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::spanned::Spanned;
use syn::{Ident, Type};

/// Extend a token stream with the KeyNaming implementation of a row that declares no order
///
/// Each field's encoding is spanned at its type, so a partition field whose type is no `OrderedKey` is
/// refused by name at the field.
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The row's name
/// * `partition_fields` - The row's partition fields, in declaration order, which a key's tuple holds
pub fn add(stream: &mut TokenStream, name: &Ident, partition_fields: &[(Ident, Type)]) {
    // a field's encoding from the key's values: the key itself for one field, its member for several
    let values: Vec<TokenStream> = partition_fields
        .iter()
        .enumerate()
        .map(|(at, (_, ty))| {
            let value = if partition_fields.len() == 1 {
                quote! { values }
            } else {
                let index = syn::Index::from(at);
                quote! { &values.#index }
            };
            encode(ty, &quote! { encode_ordered(#value, out) })
        })
        .collect();
    // from the row's own fields, and from them where the row lies archived
    let row: Vec<TokenStream> = partition_fields
        .iter()
        .map(|(ident, ty)| encode(ty, &quote! { encode_ordered(&self.#ident, out) }))
        .collect();
    let archived: Vec<TokenStream> = partition_fields
        .iter()
        .map(|(ident, ty)| encode(ty, &quote! { encode_archived(&row.#ident, out) }))
        .collect();
    // extend our token stream
    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::shared::key_names::KeyNaming for #name {
            /// Write a key's name from its values: each partition field's encoding in declaration order
            ///
            /// # Arguments
            ///
            /// * `values` - The key's values
            /// * `id` - The key's identity, which a name of a table that declares no order holds none of
            /// * `out` - Where its name is written
            fn encode_key(
                values: &<Self as ::shoal::shared::traits::PartitionKeySupport>::PartitionKey,
                id: u64,
                out: &mut ::std::vec::Vec<u8>,
            ) {
                // the buffer emptied, then each field's encoding
                let _ = id;
                out.clear();
                #(#values)*
            }

            /// Write this row's key's name, the same bytes its key's values write
            ///
            /// # Arguments
            ///
            /// * `id` - The row's partition's identity
            /// * `out` - Where its name is written
            fn key_name(&self, id: u64, out: &mut ::std::vec::Vec<u8>) {
                // the buffer emptied, then each field's encoding
                let _ = id;
                out.clear();
                #(#row)*
            }

            /// Write a row's key's name where the row lies archived, the same bytes its row writes
            ///
            /// # Arguments
            ///
            /// * `row` - The archived row
            /// * `id` - The row's partition's identity
            /// * `out` - Where its name is written
            fn key_name_archived(
                row: &<Self as ::shoal::rkyv::Archive>::Archived,
                id: u64,
                out: &mut ::std::vec::Vec<u8>,
            ) {
                // the buffer emptied, then each archived field's encoding
                let _ = id;
                out.clear();
                #(#archived)*
            }
        }
    });
}

/// One field's encoding through its type's `OrderedKey`, spanned at the type so a type that is none is named
///
/// # Arguments
///
/// * `ty` - The field's type
/// * `call` - The `OrderedKey` method called and its arguments
fn encode(ty: &Type, call: &TokenStream) -> TokenStream {
    quote_spanned! { ty.span() => <#ty as ::shoal::shared::traits::OrderedKey>::#call; }
}
