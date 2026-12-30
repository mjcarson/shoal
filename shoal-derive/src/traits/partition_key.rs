//! Generate the PartitionKeySupport trait implementation for a type

use quote::quote;
use syn::Ident;

use crate::composite_key;

/// Extend a token stream with a PartitionKeySuppport for #name implementation
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the type we are extending
/// * `partition_fields` - The fields that make up this type's partition key, in declaration order
/// * `order` - The row's declared order, if it declares one: its identity is then its placement's
///   tablet over its whole key's hash ([F163](../../../../docs/src/features/declared-order.md))
pub fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    partition_fields: &[(syn::Ident, syn::Type)],
    order: Option<&crate::order::OrderDecl>,
) {
    // get this tables name
    let table_name = name.to_string();
    // Build the partition key type
    let partition_key_type = if partition_fields.len() == 1 {
        // we have a single partition field so we can just use that type
        let (_, ty) = &partition_fields[0];
        quote! { #ty }
    } else {
        // we have multiple partition fields so well need to wrap it in a tuple
        let types: Vec<_> = partition_fields.iter().map(|(_, ty)| ty).collect();
        quote! { (#(#types),*) }
    };
    // Build hash statements for get_partition_key, one per field of this row in declaration order
    //
    // A row is hashed field by field rather than by building a tuple of its key to hand to
    // get_partition_key_from_values: a tuple of references is not the key type, and a tuple of
    // clones would copy every key on every insert. A tuple's Hash is its members' Hash in order
    // with nothing between them, so this writes the same bytes the values path writes from the
    // tuple, and for a single field it is exactly what that path did (items 92 and 198)
    let hash_row_stmts: Vec<_> = partition_fields
        .iter()
        .map(|(ident, _)| {
            quote! {
                Self::hash_field(&mut hasher, &self.#ident);
            }
        })
        .collect();
    // Build hash statements for get_partition_key_from_values
    let hash_values_stmts: Vec<_> = if partition_fields.len() == 1 {
        vec![quote! {
            Self::hash_field(&mut hasher, values);
        }]
    } else {
        partition_fields
            .iter()
            .enumerate()
            .map(|(idx, _)| {
                let index = syn::Index::from(idx);
                quote! {
                    Self::hash_field(&mut hasher, &values.#index);
                }
            })
            .collect()
    };
    // a declared order's identity: the placement fields' hash, and its bucket under a spread, gives
    // the tablet, and the whole key's hash the rest, so one placement value's partitions share a tablet
    let (finish_row, finish_values) = match order {
        Some(order) => {
            // a placement or order field reached from the row, and from the key's tuple, whose
            // members are the partition fields in declaration order with the placement fields first
            let row_place: Vec<_> = order.place.iter().map(|(ident, _)| quote! { &self.#ident }).collect();
            let row_order: Vec<_> = order.order.iter().map(|(ident, _, _)| quote! { &self.#ident }).collect();
            let tuple_index = |field: &syn::Ident| crate::order::key_value(partition_fields, field);
            let values_place: Vec<_> = order.place.iter().map(|(ident, _)| tuple_index(ident)).collect();
            let values_order: Vec<_> = order.order.iter().map(|(ident, _, _)| tuple_index(ident)).collect();
            let hash_row = crate::order::placement_hash(order, &row_place, &row_order);
            let hash_values = crate::order::placement_hash(order, &values_place, &values_order);
            (
                quote! {
                    let whole = hasher.finish();
                    #hash_row
                    ::shoal::shared::order::ordered_identity(place.finish(), whole)
                },
                quote! {
                    let whole = hasher.finish();
                    #hash_values
                    ::shoal::shared::order::ordered_identity(place.finish(), whole)
                },
            )
        }
        // every other table's identity is its whole key's hash, as it always was
        None => (quote! { hasher.finish() }, quote! { hasher.finish() }),
    };
    // build how a SHQL query's where clauses become the partitions it reads
    let shql_keys_body = if partition_fields.len() == 1 {
        single_partition_keys(&partition_fields[0])
    } else {
        composite_partition_keys(partition_fields)
    };
    // extend our token stream
    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::shared::traits::PartitionKeySupport for #name {
            /// The partition key type for this data
            type PartitionKey = #partition_key_type;

            /// The name of this table
            #[inline]
            fn name() -> &'static str {
                #table_name
            }

            /// Calculate the partition key for this row
            ///
            /// This hashes each partition field in declaration order, which is what
            /// `get_partition_key_from_values` does with the members of the key's tuple, so a
            /// row and the key naming it always hash to the same partition.
            fn get_partition_key(&self) -> u64 {
                use std::hash::Hasher;
                // hash each of our partition fields in declaration order
                let mut hasher = ::shoal::gxhash::GxHasher::default();
                #(#hash_row_stmts)*
                #finish_row
            }

            /// Calculate the partition key for this row
            ///
            /// # Arguments
            ///
            /// * `values` - The values to hash to generate our partition key
            #[inline]
            fn get_partition_key_from_values(values: &Self::PartitionKey) -> u64 {
                use std::hash::{Hash, Hasher};
                let mut hasher = ::shoal::gxhash::GxHasher::default();
                #(#hash_values_stmts)*
                #finish_values
            }
        }

        #[automatically_derived]
        impl #name {
            // Helper method to hash different field types
            fn hash_field<H: std::hash::Hasher, T: std::hash::Hash>(hasher: &mut H, value: &T) {
                value.hash(hasher);
            }

            /// Build the partition keys a SHQL query reads, from its where clauses
            ///
            /// Generated here rather than in the database's parse arm, because only this table
            /// knows its partition fields' names and types: a composite key is built field by
            /// field, in declaration order (item 41). Every query has to name one.
            ///
            /// # Arguments
            ///
            /// * `conditions` - The where clauses of the query
            /// * `clause` - Where the whole `WHERE` clause was written, which a missing key is blamed on
            /// * `query` - The original query string, for error reporting
            pub fn shql_build_partition_keys(
                conditions: &[::shoal::shared::queries::parser::WhereClause],
                clause: (usize, usize),
                query: &str,
            ) -> Result<
                Vec<<Self as ::shoal::shared::traits::PartitionKeySupport>::PartitionKey>,
                ::shoal::client::ShqlParseError,
            > {
                #shql_keys_body
            }
        }
    });
}

/// Build how a table with one partition field reads its keys from a query's where clauses
///
/// The field is named by at most one condition, since the parser rejects a field constrained
/// twice, so every partition the query reads comes from that one condition.
///
/// # Arguments
///
/// * `field` - The table's partition field (ident, type)
fn single_partition_keys(field: &(syn::Ident, syn::Type)) -> proc_macro2::TokenStream {
    let (ident, ty) = field;
    let field_name = ident.to_string();
    quote! {
        let partition_condition = conditions
            .iter()
            .find(|condition| condition.field == #field_name)
            .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                "Missing partition key in WHERE clause".to_string(),
                clause.0,
                clause.1,
                query,
            ))?;
        // a partition is located by its exact key, so there is nothing to bound it with
        let partition_values = partition_condition.as_values()
            .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                format!(
                    "'{}' is a partition key and cannot be given a range. A partition is \
                     located by its exact key, so name the ones to read with = or IN",
                    partition_condition.field,
                ),
                partition_condition.field_start,
                partition_condition.field_end,
                query,
            ))?;
        // convert each literal into the key's type
        let mut partition_keys = Vec::with_capacity(partition_values.len());
        for found in partition_values {
            let value = ::shoal::serde_json::from_value::<#ty>(found.value.clone())
                .map_err(|e| ::shoal::client::ShqlParseError::new(
                    format!("Failed to deserialize partition key: {}", e),
                    found.start,
                    found.end,
                    query,
                ))?;
            partition_keys.push(value);
        }
        Ok(partition_keys)
    }
}

/// Build how a table with a composite partition key reads its keys from a query's where clauses
///
/// Every field is named by a point or a set of them; the keys they name together are every pairing
/// of them, in declaration order, counted against the bound before any is built.
///
/// # Arguments
///
/// * `fields` - The table's partition fields, in declaration order (ident, type)
fn composite_partition_keys(fields: &[(syn::Ident, syn::Type)]) -> proc_macro2::TokenStream {
    // find each field's clause, and cross their points into every key they name together
    let read = composite_key::read(composite_key::Kind::Partition, fields);
    quote! {
        #read
        // every query has to say which partitions it reads
        keys.ok_or_else(|| ::shoal::shared::queries::parser::missing_partition_key(FIELDS, clause, query))
    }
}
