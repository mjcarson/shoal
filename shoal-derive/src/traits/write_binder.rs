//! Generate the functions that bind a parsed SHQL write to a table's typed writes
//!
//! Only the table's derive knows its fields' types and how `{Row}Update` and `{Row}Delete` hold its keys, so
//! it reads each value as its field's own type ([F172](../../../docs/src/features/shql-writes.md)).
//! `#[shoal::db]` only picks the table and wraps what comes back in its query kinds. Each function answers a
//! `BoundWrite`, which keeps the condition of a statement's `IF` with its write
//! ([F173](../../../docs/src/features/shql-conditions.md)).

use quote::{format_ident, quote};
use syn::{Ident, Type};

/// Build the expression reading a key out of the fields a write's `WHERE` names
///
/// A key of one field is that field, and a key of several is a tuple of them, as the typed queries hold it.
///
/// # Arguments
///
/// * `fields` - The key's fields, in declaration order
fn read_key(fields: &[(Ident, Type)]) -> proc_macro2::TokenStream {
    // read each field of the key as its own type
    let reads = fields.iter().map(|(ident, ty)| {
        let name = ident.to_string();
        quote! { ::shoal::shared::queries::parser::read_field::<#ty>(key, #name)? }
    });
    // only a key of several fields is a tuple
    if fields.len() == 1 {
        quote! { #(#reads)* }
    } else {
        quote! { (#(#reads),*) }
    }
}

/// Extend a token stream with the functions binding a SHQL write to a table's typed writes
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the table's row type
/// * `all_fields` - Every field of the row
/// * `partition_fields` - The fields of the partition key
/// * `sort_fields` - The fields of the sort key, empty for an unsorted table
/// * `update_fields` - The fields an update may set
/// * `filter_fields` - The fields the table's filter may name
pub fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    all_fields: &[(Ident, Type)],
    partition_fields: &[(Ident, Type)],
    sort_fields: &[(Ident, Type)],
    update_fields: &[(Ident, Type)],
    filter_fields: &[(Ident, Type)],
) {
    // build the names of this table's filter, held, update and delete structs
    let held_name = format_ident!("{}Held", name);
    let filter_name = format_ident!("{}Filter", name);
    let update_name = format_ident!("{}Update", name);
    let delete_name = format_ident!("{}Delete", name);
    // read every field of a row
    let row_fields = all_fields.iter().map(|(ident, ty)| {
        let field = ident.to_string();
        quote! { #ident: ::shoal::shared::queries::parser::read_field::<#ty>(&insert.fields, #field)? }
    });
    // read every field an update may set, those it leaves alone among them
    let set_fields = update_fields.iter().map(|(ident, ty)| {
        let field = ident.to_string();
        quote! { #ident: ::shoal::shared::queries::parser::read_set_field::<#ty>(&update.set, #field)? }
    });
    // read every field of a row a condition holds to its value, those it leaves out among them (F174)
    let any_fields: Vec<_> = all_fields
        .iter()
        .map(|(ident, ty)| {
            let field = ident.to_string();
            quote! { #ident: ::shoal::shared::queries::parser::read_set_field::<#ty>(condition, #field)? }
        })
        .collect();
    // read every field a filter may name, those it leaves out among them. a table that filters on nothing has a
    // unit struct for a filter, which the same braces build
    let held_fields: Vec<_> = filter_fields
        .iter()
        .map(|(ident, ty)| {
            let field = ident.to_string();
            quote! { #ident: ::shoal::shared::queries::parser::read_condition_field::<#ty>(condition, #field)? }
        })
        .collect();
    // hold an update or a delete to its row where its statement has an IF, whose fields are checked by then. one that
    // names filter fields alone, and no `NaN`, is the table's filter, which a cluster takes from an earlier wire than any other
    let bound = quote! {
        if condition.is_empty() {
            Ok(::shoal::shared::queries::parser::BoundWrite::Plain(write))
        } else if ::shoal::shared::queries::parser::fits_filter::<Self>(condition) {
            let filters = #filter_name { #(#held_fields),* };
            Ok(::shoal::shared::queries::parser::BoundWrite::Conditional(
                ::shoal::shared::queries::ConditionalWrite::if_matches(write, filters),
            ))
        } else {
            let held = #held_name { #(#any_fields),* };
            Ok(::shoal::shared::queries::parser::BoundWrite::Conditional(
                ::shoal::shared::queries::ConditionalWrite::if_holds(write, held),
            ))
        }
    };
    // read the key a write finds its row by, which holds a sort key only in a sorted table
    let partition_key = read_key(partition_fields);
    let sort_key = if sort_fields.is_empty() {
        quote! {}
    } else {
        let sort_key = read_key(sort_fields);
        quote! { sort_key: #sort_key, }
    };
    // extend our token stream with a function for each of the three writes
    stream.extend(quote! {
        #[automatically_derived]
        impl #name {
            /// Build the row a SHQL `INSERT` puts in, held to no row having its key by an `IF NOT EXISTS`
            ///
            /// # Arguments
            ///
            /// * `insert` - The parsed statement
            pub fn shql_bind_insert(
                insert: &::shoal::shared::queries::parser::ParsedInsert,
            ) -> Result<
                ::shoal::shared::queries::parser::BoundWrite<Self>,
                ::shoal::shared::queries::parser::WriteError,
            > {
                // check which fields it names before reading any of them
                ::shoal::shared::queries::parser::check_insert::<Self>(insert)?;
                let write = #name { #(#row_fields),* };
                Ok(if insert.if_absent {
                    ::shoal::shared::queries::parser::BoundWrite::Conditional(
                        ::shoal::shared::queries::ConditionalInsert::if_absent(write),
                    )
                } else {
                    ::shoal::shared::queries::parser::BoundWrite::Plain(write)
                })
            }

            /// Build the typed update a SHQL `UPDATE` asks for, held to its row by its `IF`
            ///
            /// # Arguments
            ///
            /// * `update` - The parsed statement
            pub fn shql_bind_update(
                update: &::shoal::shared::queries::parser::ParsedUpdate,
            ) -> Result<
                ::shoal::shared::queries::parser::BoundWrite<#update_name>,
                ::shoal::shared::queries::parser::WriteError,
            > {
                // check which fields it names before reading any of them
                ::shoal::shared::queries::parser::check_update::<Self>(update)?;
                let (key, condition) = (&update.key, &update.condition);
                let write = #update_name { partition_key: #partition_key, #sort_key #(#set_fields),* };
                #bound
            }

            /// Build the typed delete a SHQL `DELETE` asks for, held to its row by its `IF`
            ///
            /// # Arguments
            ///
            /// * `delete` - The parsed statement
            pub fn shql_bind_delete(
                delete: &::shoal::shared::queries::parser::ParsedDelete,
            ) -> Result<
                ::shoal::shared::queries::parser::BoundWrite<#delete_name>,
                ::shoal::shared::queries::parser::WriteError,
            > {
                // check which fields it names before reading any of them
                ::shoal::shared::queries::parser::check_delete::<Self>(delete)?;
                let (key, condition) = (&delete.key, &delete.condition);
                let write = #delete_name { partition_key: #partition_key, #sort_key };
                #bound
            }
        }
    });
}
