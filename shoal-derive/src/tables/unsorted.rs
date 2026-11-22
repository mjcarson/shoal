//! generate the traits and code for unsorted tables

use quote::quote;
use syn::Ident;

/// Extend a token stream with an update method for ShoalUnsortedTable
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the type we are extending
/// * `update_fields` - The fields used for updates (ident, type)
/// * `all_fields` - Every field of the row (ident, type)
/// * `fields_apart` - The field whose bytes the row keeps apart, if it names one (F155)
/// * `order_items` - The items a declared order adds, nothing for a row that declares none (F163)
pub fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    update_fields: &[(syn::Ident, syn::Type)],
    all_fields: &[(syn::Ident, syn::Type)],
    fields_apart: Option<&str>,
    order_items: &proc_macro2::TokenStream,
) {
    // build the update assignments
    let update_assignments: Vec<_> = update_fields
        .iter()
        .map(|(ident, _)| {
            quote! {
                if let Some(ref new_val) = update.update.#ident {
                    self.#ident = new_val.clone();
                }
            }
        })
        .collect();
    // a row that keeps a field's bytes apart makes its fields record from that field, every other
    // field as it is (F155)
    let apart = fields_apart.map(|apart| {
        let Some((field, _)) = all_fields.iter().find(|(ident, _)| *ident == apart) else {
            panic!("fields_apart names {apart}, which is no field of {name}");
        };
        let others: Vec<&Ident> = all_fields
            .iter()
            .map(|(ident, _)| ident)
            .filter(|ident| *ident != field)
            .collect();
        quote! {
            const KEEPS_FIELDS_APART: bool = true;

            /// This row with the bytes its field keeps apart left out, or none when it holds none
            fn fields_apart(&self) -> ::std::option::Option<Self> {
                // the field without its bytes, every other field as it is
                let #field = ::shoal::shared::traits::BytesApart::without_bytes(&self.#field)?;
                ::std::option::Option::Some(Self {
                    #field,
                    #(#others: ::std::clone::Clone::clone(&self.#others),)*
                })
            }
        }
    });
    // generate the ShoalUnsortedTable implementation
    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::shared::traits::ShoalUnsortedTable for #name {
            fn update(&mut self, update: &::shoal::shared::queries::UnsortedUpdate<Self>) {
                #(#update_assignments)*
            }

            #apart

            #order_items
        }

        /// What a partition of this table archives as, which a scan in partitions hands out (F132)
        #[automatically_derived]
        impl ::shoal::shared::partitions::PartitionedRow for #name {
            /// The unsorted layout of one row
            type Partition = ::shoal::shared::partitions::ArchivedUnsortedPartitionLayout<#name>;
        }
    });
}
