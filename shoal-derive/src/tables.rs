//! The different derive traits for shoal tables

use darling::FromField;
use quote::{format_ident, quote, quote_spanned};
use syn::ext::IdentExt;
use syn::spanned::Spanned;
use syn::Ident;

pub mod sorted;
pub mod unsorted;

/// A field attribute for columns/fields in a Shoal table
#[derive(Debug, FromField)]
#[darling(attributes(shoal))]
pub(super) struct ShoalField {
    /// The identifier for this field/column
    pub ident: Option<syn::Ident>,
    /// The type for this field/column
    pub ty: syn::Type,
    /// The position of this field in the partition key, if its in it
    #[darling(default)]
    pub partition: bool,
    /// The position of this field in the sort key, if its in it
    #[darling(default)]
    pub sort: bool,
    /// Whether this field can be used to filter what rows are returned from shoal or not
    #[darling(default)]
    pub filter: bool,
    /// Whether this field can be updated
    #[darling(default)]
    pub update: bool,
    /// Whether this fields type implements `Rearchive` itself
    ///
    /// The derive sees only the syntax of a field's type, so a nested type declared elsewhere is
    /// materialized on its own when a row is written back out of an archive. This says that the
    /// type does implement the mirror after all, and asks for it to be used
    /// ([O40](../../../docs/src/appendix/optimizations.md)).
    #[darling(default)]
    pub rearchive: bool,
    /// Whether a scan's aggregate may name this field: a sum, a least or a greatest of it
    /// ([F156](../../../docs/src/features/shard-aggregates.md))
    ///
    /// The field's type must be a number or an option of one (`AggregateField`). Like `dataset` it never
    /// reaches the schema fingerprint: a term names a field by its position, which the fingerprint pins.
    #[darling(default)]
    pub aggregate: bool,
    /// Whether this partition field places its partition: the leading fields of a declared order,
    /// whose hash chooses the tablet ([F163](../../../docs/src/features/declared-order.md))
    #[darling(default)]
    pub place: bool,
    /// Whether, and which way, this partition field orders its placement value's partitions:
    /// `order`, `order = asc` or `order = desc` (F163)
    #[darling(default)]
    pub order: Option<crate::order::OrderDir>,
    /// Whether an order index entry covers this field, so an ordered scan of it reads no partition (F163)
    #[darling(default)]
    pub cover: bool,
}

/// A field a scan's aggregate may name: its position among its row's fields, its name and its type
pub(super) type AggregateFieldSpec = (u16, syn::Ident, syn::Type);

/// The arguments for a FromShoal derive
#[derive(Debug, darling::FromAttributes)]
#[darling(attributes(shoal_table))]
pub(super) struct ShoalTable {
    /// The name of the database this table is in
    pub db: String,
    /// Whether this table can be loaded from a dataset and benchmarked by name
    ///
    /// The row must also derive `serde::Deserialize`. This never reaches the schema fingerprint
    /// ([F66](../../../docs/src/features/dataset-benchmarks.md)).
    #[darling(default)]
    pub dataset: bool,
    /// The field whose bytes an unsorted row keeps apart from its fields when archived, whose type
    /// implements `BytesApart` ([F155](../../../docs/src/features/listing-fields-apart.md))
    ///
    /// Set by a bucket's generated `ObjectMeta` row. Like `dataset` it never reaches the schema
    /// fingerprint: it changes how a node archives a row, never what a row is.
    #[darling(default)]
    pub fields_apart: Option<String>,
    /// The tablets a declared order scatters one placement value's partitions over, a power of two,
    /// required of a declared order ([F163](../../../docs/src/features/declared-order.md))
    ///
    /// It reaches the schema fingerprint only when an order is declared, so no other table's moves.
    #[darling(default)]
    pub spread: Option<u32>,
}

/// Build each filter field's check of a row, for `is_filtered_by` or `is_filtered_archived_by`
///
/// A filter holds every value its field may take, so a row matches when it holds any one of them.
/// Separate fields still have to all match, which is what makes a query naming two different fields a
/// conjunction. A field of a type the derive knows by name is looked up once its set holds it, and
/// searched in a line until then
/// ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)).
///
/// # Arguments
///
/// * `filter_fields` - The fields used for filtering (ident, type)
/// * `holds` - The lookup's method a held field is looked up by: `holds` for a row, `holds_archived`
///   for an archived one
fn filter_field_checks(filter_fields: &[(syn::Ident, syn::Type)], holds: &Ident) -> Vec<proc_macro2::TokenStream> {
    filter_fields
        .iter()
        .map(|(ident, ty)| {
            if crate::structs::filter::is_looked_up(ty) {
                // looked up in its set if it holds the field, searched in a line if not
                quote! {
                    if let Some(ref filter_vals) = filter.#ident {
                        let kept = match set.#ident {
                            Some(ref lookup) => lookup.#holds::<#ty>(filter_vals, &row.#ident),
                            None => filter_vals.iter().any(|filter_val| &row.#ident == filter_val),
                        };
                        if !kept {
                            return false;
                        }
                    }
                }
            } else {
                // a type the derive does not know by name is always searched in a line
                quote! {
                    if let Some(ref filter_vals) = filter.#ident {
                        if !filter_vals.iter().any(|filter_val| &row.#ident == filter_val) {
                            return false;
                        }
                    }
                }
            }
        })
        .collect()
}

/// Extend a token stream with a ShoalTableSupport implementation
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The name of the type we are extending
/// * `all_fields` - Every field of the row, any of which a condition may name (ident, type)
/// * `filter_fields` - The fields used for filtering (ident, type)
/// * `update_fields` - The fields used for updates (ident, type)
/// * `aggregate_fields` - The fields a scan's aggregate may name (position, ident, type)
pub(super) fn add(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    all_fields: &[(syn::Ident, syn::Type)],
    filter_fields: &[(syn::Ident, syn::Type)],
    update_fields: &[(syn::Ident, syn::Type)],
    aggregate_fields: &[AggregateFieldSpec],
) {
    // build the struct names
    let filter_name = format_ident!("{}Filter", name);
    let update_name = format_ident!("{}Update", name);
    let update_data_name = format_ident!("{}UpdateData", name);
    let projection_enum = format_ident!("{}Projection", name);
    let filter_set_name = format_ident!("{}FilterSet", name);
    // build the is_filtered checks for regular rows and for archived ones, which look a held field up
    // by `holds` and `holds_archived`
    let filter_checks = filter_field_checks(filter_fields, &format_ident!("holds"));
    let filter_archived_checks = filter_field_checks(filter_fields, &format_ident!("holds_archived"));
    // build the checks a condition naming any field judges a row by, resident and archived (F174)
    let held_name = format_ident!("{}Held", name);
    let held_checks = crate::structs::held::checks(all_fields);
    let held_archived_checks = crate::structs::held::archived_checks(all_fields);
    // and the same for one that names a `NaN` (F185)
    let same_checks = crate::structs::held::same_checks(all_fields);
    let same_archived_checks = crate::structs::held::same_archived_checks(all_fields);
    let nan_checks = crate::structs::held::nan_checks(all_fields);
    // hold each field of a type the derive knows by name for lookup, past its type's cut-over (O207)
    let looked_up: Vec<_> = filter_fields
        .iter()
        .filter(|(_, ty)| crate::structs::filter::is_looked_up(ty))
        .collect();
    let filter_set_build = if filter_fields.is_empty() {
        quote! { #filter_set_name }
    } else {
        let built = looked_up.iter().map(|(ident, ty)| {
            quote! {
                #ident: filter.#ident.as_deref().and_then(::shoal::shared::filters::Lookup::of::<#ty>),
            }
        });
        quote! { #filter_set_name { #(#built)* } }
    };
    // swap each field an update sets with the row's own, so a row is measured as an update would
    // leave it with nothing cloned (item 378)
    let update_swaps: Vec<_> = update_fields
        .iter()
        .map(|(ident, _)| {
            quote! {
                if let Some(ref mut new_val) = update.#ident {
                    ::std::mem::swap(&mut self.#ident, new_val);
                }
            }
        })
        .collect();
    // the fields a scan's aggregate may name, and each one's value where it lies archived
    let aggregates = add_aggregates(stream, name, aggregate_fields);
    let aggregate_values: Vec<_> = aggregate_fields
        .iter()
        .map(|(position, ident, ty)| {
            quote_spanned! {ty.span()=>
                #position => Some(<#ty as ::shoal::shared::aggregates::AggregateField>::number(&row.#ident)),
            }
        })
        .collect();
    // and the same of a resident row, which a partition's totals are folded from (F179)
    let aggregate_natives: Vec<_> = aggregate_fields
        .iter()
        .map(|(position, ident, ty)| {
            quote_spanned! {ty.span()=>
                #position => Some(<#ty as ::shoal::shared::aggregates::AggregateField>::native(&self.#ident)),
            }
        })
        .collect();
    // every field a scan may be grouped by or count, what kind of key each is, and each one's value (F175)
    let groups = add_groups(stream, name, all_fields);
    let group_infos: Vec<_> = all_fields
        .iter()
        .map(|(ident, ty)| {
            let field = ident.unraw().to_string();
            quote_spanned! {ty.span()=>
                ::shoal::shared::groups::GroupFieldInfo {
                    name: #field,
                    kind: (&::shoal::shared::groups::Probe::<#ty>::new()).kind(),
                    optional: (&::shoal::shared::groups::Probe::<#ty>::new()).is_optional(),
                },
            }
        })
        .collect();
    let group_keys: Vec<_> = (0u16..)
        .zip(all_fields)
        .map(|(position, (ident, ty))| {
            quote_spanned! {ty.span()=>
                #position => (&::shoal::shared::groups::Probe::<#ty>::new()).key_of(&row.#ident),
            }
        })
        .collect();
    let group_fills: Vec<_> = (0u16..)
        .zip(all_fields)
        .map(|(position, (ident, ty))| {
            quote_spanned! {ty.span()=>
                #position => Some((&::shoal::shared::groups::Probe::<#ty>::new()).is_filled(&row.#ident)),
            }
        })
        .collect();
    // and the same of a resident row, which a scan's null tests are held to on its loop (F180)
    let group_fills_native: Vec<_> = (0u16..)
        .zip(all_fields)
        .map(|(position, (ident, ty))| {
            quote_spanned! {ty.span()=>
                #position => Some((&::shoal::shared::groups::Probe::<#ty>::new()).is_filled_native(&self.#ident)),
            }
        })
        .collect();
    // generate the ShoalTableSupport implementation
    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::shared::traits::ShoalTableSupport for #name {
            /// The updates that can be applied to this table
            type Update = #update_name;

            /// The server facing updates that can be applied to this table (just the updates no keys)
            type UpdateData = #update_data_name;

            /// Any filters to apply when listing/crawling rows
            type Filters = #filter_name;

            /// What a conditional write may expect of any field of a row (F174)
            type Held = #held_name;

            /// The filter's long fields' values held for lookup (O207)
            type FilterSet = #filter_set_name;

            /// The subsets of this tables rows that a get can ask to be answered with
            type Projection = #projection_enum;

            /// The fields a scan's aggregate may name
            type Aggregates = #aggregates;

            /// The value of the field at a position where it lies archived, if a scan's aggregate may name it
            fn aggregate_value(
                position: u16,
                row: &<Self as ::shoal::rkyv::Archive>::Archived,
            ) -> Option<Option<::shoal::shared::aggregates::Number>> {
                match position {
                    #(#aggregate_values)*
                    _ => None,
                }
            }

            /// The value of the field at a position of a resident row, if an aggregate may name it (F179)
            fn aggregate_native(&self, position: u16) -> Option<Option<::shoal::shared::aggregates::Number>> {
                match position {
                    #(#aggregate_natives)*
                    _ => None,
                }
            }

            /// The fields a scan may be grouped by or count
            type Groups = #groups;

            /// Every field's name, what kind of key it is and whether it is optional, which its own type says (F175)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn group_fields() -> &'static [::shoal::shared::groups::GroupFieldInfo] {
                use ::shoal::shared::groups::{Emptied as _, Filled as _, Keyed as _, Unkeyed as _};
                static FIELDS: ::std::sync::LazyLock<Vec<::shoal::shared::groups::GroupFieldInfo>> =
                    ::std::sync::LazyLock::new(|| vec![#(#group_infos)*]);
                &FIELDS
            }

            /// The value of the field at a position as a group's key, if its type's values are keys (F175)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn group_key(
                position: u16,
                row: &<Self as ::shoal::rkyv::Archive>::Archived,
            ) -> Option<::shoal::shared::groups::GroupKeyRef<'_>> {
                use ::shoal::shared::groups::{Keyed as _, Unkeyed as _};
                match position {
                    #(#group_keys)*
                    _ => None,
                }
            }

            /// Whether the row has a value for the field at a position, which only an empty option has not (F175)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn has_value(position: u16, row: &<Self as ::shoal::rkyv::Archive>::Archived) -> Option<bool> {
                use ::shoal::shared::groups::{Emptied as _, Filled as _};
                match position {
                    #(#group_fills)*
                    _ => None,
                }
            }

            /// Whether this resident row has a value for the field at a position (F180)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn has_value_native(&self, position: u16) -> Option<bool> {
                use ::shoal::shared::groups::{Emptied as _, Filled as _};
                match position {
                    #(#group_fills_native)*
                    _ => None,
                }
            }

            /// Swap every field an update sets with this row's own (item 378)
            fn swap_update(&mut self, update: &mut Self::UpdateData) {
                let _ = &update;
                #(#update_swaps)*
            }

            /// What this row's archive measures, the same on every copy that holds it (item 378)
            fn archived_len(&self) -> ::std::result::Result<usize, ::shoal::rkyv::rancor::Error> {
                ::shoal::shared::traits::archived_len(self)
            }

            /// Hold the filter's long fields' values for lookup, once for every row it is held to (O207)
            fn filter_set(filter: &Self::Filters) -> Self::FilterSet {
                let _ = &filter;
                #filter_set_build
            }

            /// Whether a row passes the filter, its held fields looked up and the rest searched in a line
            fn is_filtered_by(filter: &Self::Filters, set: &Self::FilterSet, row: &Self) -> bool {
                let _ = &set;
                #(#filter_checks)*
                true
            }

            /// Whether an archived row passes the filter, its held fields looked up and the rest searched
            /// in a line
            fn is_filtered_archived_by(
                filter: &Self::Filters,
                set: &Self::FilterSet,
                row: &<Self as ::shoal::rkyv::Archive>::Archived,
            ) -> bool {
                let _ = &set;
                #(#filter_archived_checks)*
                true
            }

            /// Whether a row holds every value a condition expects of it (F174)
            fn is_held(held: &Self::Held, row: &Self) -> bool {
                #(#held_checks)*
                true
            }

            /// Whether an archived row holds every value a condition expects of it, each field named read out of
            /// it and compared as a resident row's is (F174)
            fn is_held_archived(held: &Self::Held, row: &<Self as ::shoal::rkyv::Archive>::Archived) -> bool {
                #(#held_archived_checks)*
                true
            }

            /// Whether a row holds every value a condition expects of it, a `NaN` being held by any other (F185)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn is_held_same(held: &Self::Held, row: &Self) -> bool {
                use ::shoal::shared::queries::{SameByEquality as _, SameInside as _};
                #(#same_checks)*
                true
            }

            /// Whether an archived row holds every value a condition expects of it, each field named read out of it
            /// and compared as a resident row's is, a `NaN` being held by any other (F185)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn is_held_same_archived(held: &Self::Held, row: &<Self as ::shoal::rkyv::Archive>::Archived) -> bool {
                use ::shoal::shared::queries::{SameByEquality as _, SameInside as _};
                #(#same_archived_checks)*
                true
            }

            /// Whether a condition names a value with a `NaN` in it (F185)
            #[allow(clippy::needless_borrow, unused_imports)]
            fn names_nan(held: &Self::Held) -> bool {
                use ::shoal::shared::queries::{SameByEquality as _, SameInside as _};
                #(#nan_checks)*
                false
            }
        }

        /// A whole row is the identity projection of itself
        ///
        /// This is what lets a projected get and an unprojected one be the same code path: a
        /// scan is generic in what it is building, and a get that named no projection builds
        /// this one. Both conversions are what a get has always done, so once they are inlined
        /// an unprojected get costs exactly what it did before projections existed.
        #[automatically_derived]
        impl ::shoal::shared::traits::ShoalProjection for #name {
            /// A row projects its own table
            type Row = #name;

            /// The identity projection of a row fingerprints as the row it is
            ///
            /// There is nothing here the table does not already fold in, so borrowing its
            /// constant is what keeps the two from ever disagreeing about the same fields.
            const SCHEMA_FINGERPRINT: u64 =
                <#name as ::shoal::shared::traits::TableSchemaSupport>::SCHEMA_FINGERPRINT;

            /// The whole row is the projection a get gets when it names none
            const PROJECTION: #projection_enum = #projection_enum::Full;

            /// A row is its own identity projection, so a resident one is answered where it lies
            ///
            /// This is the one impl in the system that can set this, because it is the one where
            /// `Self::Row` and `Self` are the same type. A get that named no projection therefore
            /// answers with the rows the partition already holds rather than with clones of them
            /// ([O2](../../../docs/src/appendix/optimizations.md)).
            const IDENTITY: Option<fn(&#name) -> &Self> = Some(|row| row);

            /// And an archived one is written back out of the archive it was read from
            ///
            /// The archived twin of the constant above, set by the same impl for the same reason:
            /// this is the one place where `Self::Row` and `Self` are the same type, so it is the
            /// one place where a row's archived form and this projection's archived form are the
            /// same bytes ([O40](../../../docs/src/appendix/optimizations.md)).
            const ARCHIVED_IDENTITY: Option<
                fn(&<#name as ::shoal::rkyv::Archive>::Archived) -> &<Self as ::shoal::rkyv::Archive>::Archived,
            > = Some(|row| row);

            /// Build a whole row from a resident one, which is a clone
            ///
            /// # Arguments
            ///
            /// * `row` - The row to project
            #[inline]
            fn from_row(row: &#name) -> Self {
                row.clone()
            }

            /// Build a whole row from an archived one, which is a deserialize
            ///
            /// # Arguments
            ///
            /// * `row` - The archived row to project
            #[inline]
            fn from_archived(row: &<#name as ::shoal::rkyv::Archive>::Archived) -> Self {
                <#name as ::shoal::shared::traits::RkyvSupport>::deserialize(row).unwrap()
            }
        }
    });
}

/// The different types of tables
///
/// Read off a table field's type name by `schema::build`, which is where a type that names
/// neither kind, or both, is refused with a span.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TableKinds {
    /// Treats each partition as a single value (key/value store)
    Unsorted,
    /// Partition in this table can contain many sorted rows
    Sorted,
}

impl TableKinds {
    /// Get the name of the query enum a table of this kind is queried with
    ///
    /// The two enums are the same shape and differ only in whether a partition holds one row
    /// or many, so anything generated once per table kind names the type through this rather
    /// than repeating the match.
    pub fn query_type(&self) -> Ident {
        // each kind has exactly one query enum
        match self {
            TableKinds::Unsorted => format_ident!("UnsortedQuery"),
            TableKinds::Sorted => format_ident!("SortedQuery"),
        }
    }
}

/// Generate the enum of the fields a scan's aggregate may name, `{Row}Aggregate`, and return the type a
/// table's `Aggregates` is: that enum, or `NoAggregates` when no field is marked
/// ([F156](../../../docs/src/features/shard-aggregates.md))
///
/// A variant's discriminant is nothing a peer reads: each field is named on the wire by its position, and
/// each variant's kind is its type's `AggregateField::KIND`, which fails to compile at the field's type
/// when it is not a number.
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The row's name
/// * `aggregate_fields` - The fields marked `#[shoal(aggregate)]` (position, ident, type)
fn add_aggregates(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    aggregate_fields: &[AggregateFieldSpec],
) -> proc_macro2::TokenStream {
    // a table with no field marked names no enum of its own
    if aggregate_fields.is_empty() {
        return quote! { ::shoal::shared::aggregates::NoAggregates };
    }
    let enum_name = format_ident!("{}Aggregate", name);
    // each field's variant, named in pascal case, and its name as written
    let variants: Vec<Ident> = aggregate_fields
        .iter()
        .map(|(_, ident, _)| {
            format_ident!(
                "{}",
                crate::utils::snake_to_pascal_case(&ident.unraw().to_string()),
                span = ident.span()
            )
        })
        .collect();
    let names: Vec<String> = aggregate_fields
        .iter()
        .map(|(_, ident, _)| ident.unraw().to_string())
        .collect();
    let positions: Vec<u16> = aggregate_fields.iter().map(|(position, _, _)| *position).collect();
    let kinds: Vec<_> = aggregate_fields
        .iter()
        .map(|(_, _, ty)| {
            quote_spanned! {ty.span()=>
                <#ty as ::shoal::shared::aggregates::AggregateField>::KIND
            }
        })
        .collect();
    let docs: Vec<String> = names
        .iter()
        .map(|field| format!("The field `{field}`"))
        .collect();
    let enum_doc = format!("The fields of a `{name}` a scan's aggregate may name");
    stream.extend(quote! {
        #[doc = #enum_doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum #enum_name {
            #(
                #[doc = #docs]
                #variants,
            )*
        }

        #[automatically_derived]
        impl ::shoal::shared::aggregates::AggregateFields for #enum_name {
            /// The field's position among its row's fields
            fn position(self) -> u16 {
                match self {
                    #(Self::#variants => #positions,)*
                }
            }

            /// What kind of number the field is
            fn kind(self) -> ::shoal::shared::aggregates::AggregateKind {
                match self {
                    #(Self::#variants => #kinds,)*
                }
            }

            /// The field's name
            fn name(self) -> &'static str {
                match self {
                    #(Self::#variants => #names,)*
                }
            }

            /// The field at a position, if it is one that aggregates
            fn from_position(position: u16) -> Option<Self> {
                match position {
                    #(#positions => Some(Self::#variants),)*
                    _ => None,
                }
            }

            /// The field of a name, if it is one that aggregates
            fn from_name(name: &str) -> Option<Self> {
                match name {
                    #(#names => Some(Self::#variants),)*
                    _ => None,
                }
            }
        }
    });
    quote! { #enum_name }
}

/// Generate the enum of every field of a row, `{Row}Group`, which a scan is grouped by and counts, and return its
/// name ([F175](../../../docs/src/features/grouped-aggregates.md))
///
/// Every field has a variant, since a count of a field's rows takes any type: whether a field's values can be a
/// group's key is its type's to say, which the derive cannot see through an alias, so a scan that groups by one
/// whose cannot is refused by name as it is asked.
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The row's name
/// * `all_fields` - Every field of the row, in the order they were declared (ident, type)
fn add_groups(
    stream: &mut proc_macro2::TokenStream,
    name: &Ident,
    all_fields: &[(syn::Ident, syn::Type)],
) -> proc_macro2::TokenStream {
    let enum_name = format_ident!("{}Group", name);
    // each field's variant, named in pascal case, its name as written and its position
    let variants: Vec<Ident> = all_fields
        .iter()
        .map(|(ident, _)| {
            format_ident!(
                "{}",
                crate::utils::snake_to_pascal_case(&ident.unraw().to_string()),
                span = ident.span()
            )
        })
        .collect();
    let names: Vec<String> = all_fields
        .iter()
        .map(|(ident, _)| ident.unraw().to_string())
        .collect();
    let positions: Vec<u16> = (0u16..).take(all_fields.len()).collect();
    let docs: Vec<String> = names.iter().map(|field| format!("The field `{field}`")).collect();
    let enum_doc = format!("The fields of a `{name}` a scan may be grouped by or count");
    stream.extend(quote! {
        #[doc = #enum_doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum #enum_name {
            #(
                #[doc = #docs]
                #variants,
            )*
        }

        #[automatically_derived]
        impl ::shoal::shared::groups::GroupFields for #enum_name {
            /// The field's position among its row's fields
            fn position(self) -> u16 {
                match self {
                    #(Self::#variants => #positions,)*
                }
            }

            /// The field's name
            fn name(self) -> &'static str {
                match self {
                    #(Self::#variants => #names,)*
                }
            }

            /// The field of a name
            fn from_name(name: &str) -> Option<Self> {
                match name {
                    #(#names => Some(Self::#variants),)*
                    _ => None,
                }
            }
        }
    });
    quote! { #enum_name }
}
