//! Generate a filter struct for a type

use quote::{format_ident, quote};
use syn::Ident;

/// The types the derive holds a filter field's values for lookup as, known by name
/// ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
const LOOKED_UP: [&str; 13] = [
    "String", "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize",
];

/// Whether a filter field's type is one whose values are held for lookup past its cut-over
///
/// The derive sees only a field's type's syntax, so it knows `String` and the integer primitives by
/// their last segment's name, with no generics. Anything else, an alias of one of them included, is
/// searched in a line, as every filter was before O207.
///
/// # Arguments
///
/// * `ty` - The filter field's type
pub(crate) fn is_looked_up(ty: &syn::Type) -> bool {
    // a plain path, its last segment one of the names and taking no arguments
    let syn::Type::Path(path) = ty else {
        return false;
    };
    if path.qself.is_some() {
        return false;
    }
    path.path.segments.last().is_some_and(|last| {
        last.arguments.is_none() && LOOKED_UP.iter().any(|name| last.ident == name)
    })
}

/// Extend a token stream with a Filter struct definition
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the type we are extending
/// * `filter_fields` - The fields to include in the filter struct (ident, type)
pub fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    filter_fields: &[(syn::Ident, syn::Type)],
) {
    // Build the filter struct name, and its set's
    let filter_name = format_ident!("{}Filter", name);
    let filter_set_name = format_ident!("{}FilterSet", name);

    // If no filter fields, create an empty struct
    if filter_fields.is_empty() {
        stream.extend(quote! {
            #[derive(Debug, Clone, ::shoal::rkyv::Archive, ::shoal::rkyv::Serialize, ::shoal::rkyv::Deserialize, Default)]
            #[rkyv(derive(Debug))]
            pub struct #filter_name;

            /// This table's filter held for lookup, which holds nothing since it filters on nothing (O207)
            #[derive(Debug, Clone, Default)]
            pub struct #filter_set_name;

            #[automatically_derived]
            impl ::shoal::shared::traits::RkyvSupport for #filter_name {}

            #[automatically_derived]
            impl #name {
                /// Build filters for this table from a set of SHQL where conditions
                ///
                /// This table has no filterable fields, so there is never anything to build.
                ///
                /// # Arguments
                ///
                /// * `conditions` - The where conditions to build filters from
                /// * `query` - The original query string (for error reporting)
                pub fn shql_build_filters(
                    conditions: &[::shoal::shared::queries::parser::WhereClause],
                    query: &str,
                ) -> Result<Option<#filter_name>, ::shoal::client::ShqlParseError> {
                    // this table has no filterable fields so there is nothing to build
                    let _ = (conditions, query);
                    Ok(None)
                }
            }
        });
        return;
    }

    // Build the fields for the filter struct
    //
    // a field holds every value it was given rather than a single one, so that `=` and `IN`
    // are the same filter with one and several values in it
    let fields = filter_fields.iter().map(|(ident, ty)| {
        quote! {
            pub #ident: Option<Vec<#ty>>
        }
    });

    // Build the per field extraction steps used when building filters from a SHQL query
    let build_steps = filter_fields.iter().map(|(ident, ty)| {
        let field_name_str = ident.to_string();
        quote! {
            // look for a where condition naming this filter field
            if let Some(condition) = conditions.iter().find(|cond| cond.field == #field_name_str) {
                // a filter is a membership test, so there is nothing to bound it with
                let condition_values = condition.as_values()
                    .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                        format!(
                            "'{}' is a filter and cannot be given a range. A filter checks a row \
                             against the values it may take, so name them with = or IN. Only a \
                             sort key can be bounded, because it is what a partition is ordered by",
                            #field_name_str,
                        ),
                        condition.field_start,
                        condition.field_end,
                        query,
                    ))?;
                // a condition may name several values, all of which this field may take
                let mut values = Vec::with_capacity(condition_values.len());
                // convert each literal from the query into this field's type
                for found in condition_values {
                    let value = ::shoal::serde_json::from_value::<#ty>(found.value.clone())
                        .map_err(|error| ::shoal::client::ShqlParseError::new(
                            format!("Failed to deserialize filter '{}': {}", #field_name_str, error),
                            found.start,
                            found.end,
                            query,
                        ))?;
                    values.push(value);
                }
                // set this filter and remember that we have at least one
                filters.#ident = Some(values);
                any_set = true;
            }
        }
    });

    // Build the fields of the filter's set: a lookup for each field of a type it knows by name (O207)
    let set_fields = filter_fields
        .iter()
        .filter(|(_, ty)| is_looked_up(ty))
        .map(|(ident, _)| {
            let doc = format!(
                " `{ident}`'s values held for lookup, none while they are few enough to search in a line"
            );
            quote! {
                #[doc = #doc]
                pub #ident: Option<::shoal::shared::filters::Lookup>
            }
        });

    // Generate the filter struct
    stream.extend(quote! {
        #[derive(Debug, Clone, ::shoal::rkyv::Archive, ::shoal::rkyv::Serialize, ::shoal::rkyv::Deserialize, Default)]
        #[rkyv(derive(Debug))]
        pub struct #filter_name {
            #(#fields),*
        }

        /// This table's filter with its long fields' values held for lookup, built once for every row it
        /// is held to: a scan builds it once a page and a get once on each shard
        /// (O207)
        ///
        /// A field of a type the derive knows by name (`String` and the integer primitives) is held here
        /// once its values are more than its type's cut-over. The rest are searched in a line.
        #[derive(Debug, Clone, Default)]
        pub struct #filter_set_name {
            #(#set_fields),*
        }

        #[automatically_derived]
        impl ::shoal::shared::traits::RkyvSupport for #filter_name {}

        #[automatically_derived]
        impl #name {
            /// Build filters for this table from a set of SHQL where conditions
            ///
            /// Any condition naming a filterable field is converted into the matching field on
            /// this table's filter struct. Conditions on partition or sort keys are left alone
            /// since they are handled separately by the generated parse arm.
            ///
            /// # Arguments
            ///
            /// * `conditions` - The where conditions to build filters from
            /// * `query` - The original query string (for error reporting)
            ///
            /// # Returns
            ///
            /// The filters to apply, or None if no condition named a filterable field
            pub fn shql_build_filters(
                conditions: &[::shoal::shared::queries::parser::WhereClause],
                query: &str,
            ) -> Result<Option<#filter_name>, ::shoal::client::ShqlParseError> {
                // start with an empty set of filters
                let mut filters = #filter_name::default();
                // track whether any condition actually set a filter
                let mut any_set = false;
                // try to pull each filterable field out of our conditions
                #(#build_steps)*
                // only return filters if at least one was set
                if any_set {
                    Ok(Some(filters))
                } else {
                    Ok(None)
                }
            }
        }
    });
}
