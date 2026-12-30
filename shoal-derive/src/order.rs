//! A declared order: its rules, and what a declared table's derive generates
//! ([F163](../../../docs/src/features/declared-order.md))
//!
//! A persistent unsorted table may name placement fields, `#[shoal(partition, place)]`, order fields,
//! `#[shoal(partition, order)]` or `order = desc`, covered fields, `#[shoal(cover)]`, and its spread,
//! `#[shoal_table(.., spread = N)]` ([W8](../../../docs/src/future-work/scans/declared-order.md)).
//! [`judge`] holds a declaration to its rules, each refused by name where it is broken, and [`add`]
//! generates its placement, order and entry types and their encodings.

use darling::FromMeta;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Ident, Type};

/// The most tablets a spread scatters one placement value over: every tablet
const MAX_SPREAD: u32 = 4096;

/// Which way an order field orders
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrderDir {
    /// Ascending, the default
    Asc,
    /// Descending: its encoding's every byte inverted
    Desc,
}

impl FromMeta for OrderDir {
    /// A bare `order` is ascending
    fn from_word() -> darling::Result<Self> {
        Ok(OrderDir::Asc)
    }

    /// `order = desc`, `order = asc`, or either as a string
    ///
    /// # Arguments
    ///
    /// * `expr` - The value after the `=`
    fn from_expr(expr: &syn::Expr) -> darling::Result<Self> {
        match expr {
            // a bare word, as W8 writes it
            syn::Expr::Path(path) if path.path.is_ident("desc") => Ok(OrderDir::Desc),
            syn::Expr::Path(path) if path.path.is_ident("asc") => Ok(OrderDir::Asc),
            // or a string of one
            syn::Expr::Lit(lit) => Self::from_value(&lit.lit),
            _ => Err(darling::Error::custom("an order is `asc` or `desc`").with_span(expr)),
        }
    }

    /// `order = "desc"` or `order = "asc"`
    ///
    /// # Arguments
    ///
    /// * `value` - The string
    fn from_string(value: &str) -> darling::Result<Self> {
        match value {
            "desc" => Ok(OrderDir::Desc),
            "asc" => Ok(OrderDir::Asc),
            _ => Err(darling::Error::custom("an order is `asc` or `desc`")),
        }
    }
}

/// The roles one field of a row was given, as the declaration's rules and its columns read them
pub(crate) struct FieldRoles {
    /// The field's name
    pub ident: Ident,
    /// The field's type
    pub ty: Type,
    /// Whether it is a partition field
    pub partition: bool,
    /// Whether it places
    pub place: bool,
    /// Whether, and which way, it orders
    pub order: Option<OrderDir>,
    /// Whether an entry covers it
    pub cover: bool,
    /// Whether an update may set it
    pub update: bool,
    /// Whether it is a sort field
    pub sort: bool,
    /// Whether a filter may name it
    pub filter: bool,
    /// Whether a scan's aggregate may name it
    pub aggregate: bool,
}

/// A declaration that keeps every rule
pub(crate) struct OrderDecl {
    /// The placement fields, leading, in declaration order
    pub place: Vec<(Ident, Type)>,
    /// The order fields, in declaration order, and which way each orders
    pub order: Vec<(Ident, Type, OrderDir)>,
    /// The covered fields, in declaration order
    pub cover: Vec<(Ident, Type)>,
    /// The table's spread
    pub spread: u32,
}

impl OrderDecl {
    /// The fingerprint role bits a field adds as a part of this declaration
    ///
    /// # Arguments
    ///
    /// * `name` - The field's name
    pub fn role_bits(&self, name: &str) -> u8 {
        // bit 4 places, bit 5 orders, bit 6 descends, bit 7 is covered
        let mut bits = 0u8;
        if self.place.iter().any(|(ident, _)| ident == name) {
            bits |= 1 << 4;
        }
        if let Some((_, _, dir)) = self.order.iter().find(|(ident, _, _)| ident == name) {
            bits |= 1 << 5;
            if *dir == OrderDir::Desc {
                bits |= 1 << 6;
            }
        }
        if self.cover.iter().any(|(ident, _)| ident == name) {
            bits |= 1 << 7;
        }
        bits
    }
}

/// Hold a row's fields and its table's spread to a declared order's rules
///
/// Returns none for a row that declares no order. Every rule a declaration breaks is refused by name
/// with the span of what broke it.
///
/// # Arguments
///
/// * `name` - The row's name, whose span a rule about the whole table is refused at
/// * `fields` - Every field's roles, in declaration order
/// * `spread` - The table's spread, if it names one
/// * `sorted` - Whether the table is sorted, which may not declare an order
pub(crate) fn judge(
    name: &Ident,
    fields: &[FieldRoles],
    spread: Option<u32>,
    sorted: bool,
) -> Result<Option<OrderDecl>, syn::Error> {
    // a row that names no role of a declared order declares none
    let named = fields.iter().find(|field| field.place || field.order.is_some() || field.cover);
    if named.is_none() && spread.is_none() {
        return Ok(None);
    }
    // a sorted table keeps a partition's rows in order already, and its last row is not known at apply
    if sorted {
        let span = named.map_or_else(|| name.span(), |field| field.ident.span());
        return Err(syn::Error::new(
            span,
            "a sorted table cannot declare an order: only a persistent unsorted table keeps an order \
             index, since a sorted partition's last row is not known when a write applies",
        ));
    }
    // every field's roles alone
    for field in fields {
        if field.place && !field.partition {
            return Err(syn::Error::new(
                field.ident.span(),
                format!("`{}` places but is no partition field: write `#[shoal(partition, place)]`", field.ident),
            ));
        }
        if field.order.is_some() && !field.partition {
            return Err(syn::Error::new(
                field.ident.span(),
                format!("`{}` orders but is no partition field: write `#[shoal(partition, order)]`", field.ident),
            ));
        }
        if field.place && field.order.is_some() {
            return Err(syn::Error::new(
                field.ident.span(),
                format!("`{}` cannot both place and order a partition", field.ident),
            ));
        }
        if field.cover && field.partition {
            return Err(syn::Error::new(
                field.ident.span(),
                format!(
                    "`{}` is a partition field, whose value every entry holds already: only another field is covered",
                    field.ident
                ),
            ));
        }
        if field.update && (field.place || field.order.is_some()) {
            return Err(syn::Error::new(
                field.ident.span(),
                format!("`{}` places or orders a partition, so an update cannot set it", field.ident),
            ));
        }
    }
    // the partition fields: every one places or orders, and the placement fields lead
    let mut place = Vec::new();
    let mut order = Vec::new();
    for field in fields.iter().filter(|field| field.partition) {
        match (field.place, field.order) {
            (true, _) if !order.is_empty() => {
                return Err(syn::Error::new(
                    field.ident.span(),
                    format!("`{}` places after an order field: a declared order's placement fields lead", field.ident),
                ))
            }
            (true, _) => place.push((field.ident.clone(), field.ty.clone())),
            (false, Some(dir)) => order.push((field.ident.clone(), field.ty.clone(), dir)),
            (false, None) => {
                return Err(syn::Error::new(
                    field.ident.span(),
                    format!(
                        "`{}` neither places nor orders: every partition field of a declared order is \
                         `place` or `order`",
                        field.ident
                    ),
                ))
            }
        }
    }
    if place.is_empty() {
        return Err(syn::Error::new(
            name.span(),
            format!("`{name}` declares an order with no placement field: one at least is `#[shoal(partition, place)]`"),
        ));
    }
    if order.is_empty() {
        return Err(syn::Error::new(
            name.span(),
            format!("`{name}` declares an order with no order field: one at least is `#[shoal(partition, order)]`"),
        ));
    }
    // the spread, named and sane: a spread that evens a load depends on the cluster, so none is assumed
    let Some(spread) = spread else {
        return Err(syn::Error::new(
            name.span(),
            format!(
                "`{name}` declares an order but names no spread: write `#[shoal_table(.., spread = N)]`, a \
                 power of two up to {MAX_SPREAD}, `spread = 1` for every partition of a placement value in one tablet"
            ),
        ));
    };
    if spread == 0 || !spread.is_power_of_two() || spread > MAX_SPREAD {
        return Err(syn::Error::new(
            name.span(),
            format!("`{name}`'s spread is {spread}: a spread is a power of two from 1 to {MAX_SPREAD}"),
        ));
    }
    // and the covered fields, in declaration order
    let cover = fields
        .iter()
        .filter(|field| field.cover)
        .map(|field| (field.ident.clone(), field.ty.clone()))
        .collect();
    Ok(Some(OrderDecl {
        place,
        order,
        cover,
        spread,
    }))
}

/// The statements that hash a declared row's placement into `place`, its bucket last under a spread
///
/// # Arguments
///
/// * `decl` - The declaration
/// * `values` - How a placement field is reached: `self.field`, or `values.N`
/// * `order_values` - How an order field is reached, for the bucket's encoding
pub(crate) fn placement_hash(
    decl: &OrderDecl,
    values: &[TokenStream],
    order_values: &[TokenStream],
) -> TokenStream {
    // each placement field hashed as a partition key hashes it
    let hashes: Vec<_> = values
        .iter()
        .map(|value| quote! { Self::hash_field(&mut place, #value); })
        .collect();
    // and under a spread, the bucket its order fields' encoding falls in
    let bucket = if decl.spread > 1 {
        let spread = decl.spread;
        let encodes = order_encodes(decl, order_values, &quote! { scratch });
        quote! {
            let bucket: u32 = ::shoal::shared::order::with_scratch(|scratch| {
                #(#encodes)*
                ::shoal::shared::order::spread_bucket(scratch, #spread)
            });
            Self::hash_field(&mut place, &bucket);
        }
    } else {
        quote! {}
    };
    quote! {
        let mut place = ::shoal::gxhash::GxHasher::default();
        #(#hashes)*
        #bucket
    }
}

/// A placement or order field reached from a key's tuple of values, `&values.N`: the tuple's members are
/// the partition fields in declaration order with the placement fields first, and a declared table has
/// at least two, so its key is always a tuple
///
/// # Arguments
///
/// * `partition_fields` - The row's partition fields, in declaration order
/// * `field` - The placement or order field
pub(crate) fn key_value(partition_fields: &[(Ident, Type)], field: &Ident) -> TokenStream {
    // the field's place among the partition fields is its member of the tuple
    let position = partition_fields
        .iter()
        .position(|(ident, _)| ident == field)
        .expect("a declared field is a partition field");
    let index = syn::Index::from(position);
    quote! { &values.#index }
}

/// The statements that append each order field's encoding to a buffer, a descending one inverted
///
/// # Arguments
///
/// * `decl` - The declaration
/// * `values` - How each order field is reached, as a reference
/// * `out` - The buffer
fn order_encodes(decl: &OrderDecl, values: &[TokenStream], out: &TokenStream) -> Vec<TokenStream> {
    decl.order
        .iter()
        .zip(values)
        .map(|((_, _, dir), value)| match dir {
            OrderDir::Asc => quote! { ::shoal::shared::traits::OrderedKey::encode_ordered(#value, #out); },
            OrderDir::Desc => quote! { ::shoal::shared::traits::encode_desc(#value, #out); },
        })
        .collect()
}

/// Generate a declared table's placement, order and entry types and its `OrderedTable` impl, and
/// return the items its `ShoalUnsortedTable` impl gains
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `name` - The row's name
/// * `decl` - Its declaration
/// * `partition_fields` - The row's partition fields, in declaration order, which a key's tuple holds
/// * `update_fields` - The fields an update may set, whose new values a cover takes
pub(crate) fn add(
    stream: &mut TokenStream,
    name: &Ident,
    decl: &OrderDecl,
    partition_fields: &[(Ident, Type)],
    update_fields: &[(Ident, Type)],
) -> TokenStream {
    // the generated types' names
    let placement_name = format_ident!("{}Placement", name);
    let order_name = format_ident!("{}Order", name);
    let entry_name = format_ident!("{}Entry", name);
    // each field list's names and types
    let place_idents: Vec<&Ident> = decl.place.iter().map(|(ident, _)| ident).collect();
    let place_types: Vec<&Type> = decl.place.iter().map(|(_, ty)| ty).collect();
    let order_idents: Vec<&Ident> = decl.order.iter().map(|(ident, _, _)| ident).collect();
    let order_types: Vec<&Type> = decl.order.iter().map(|(_, ty, _)| ty).collect();
    let order_desc: Vec<bool> = decl.order.iter().map(|(_, _, dir)| *dir == OrderDir::Desc).collect();
    let cover_idents: Vec<&Ident> = decl.cover.iter().map(|(ident, _)| ident).collect();
    let cover_types: Vec<&Type> = decl.cover.iter().map(|(_, ty)| ty).collect();
    // each field's name, as SHQL names it (F169)
    let place_strs: Vec<String> = place_idents.iter().map(|ident| ident.to_string()).collect();
    let order_strs: Vec<String> = order_idents.iter().map(|ident| ident.to_string()).collect();
    let cover_strs: Vec<String> = cover_idents.iter().map(|ident| ident.to_string()).collect();
    let spread = decl.spread;
    // a placement value's hash, from a placement struct's fields
    let placement_values: Vec<TokenStream> = place_idents.iter().map(|ident| quote! { &placement.#ident }).collect();
    let placement_hash_stmts: Vec<_> = placement_values
        .iter()
        .map(|value| quote! { #name::hash_field(&mut place, #value); })
        .collect();
    let bucket_stmt = if spread > 1 {
        quote! { #name::hash_field(&mut place, &bucket); }
    } else {
        quote! { let _ = bucket; }
    };
    // an order value's encoding, from an order struct's fields
    let order_struct_values: Vec<TokenStream> = order_idents.iter().map(|ident| quote! { &order.#ident }).collect();
    let order_struct_encodes = order_encodes(decl, &order_struct_values, &quote! { out });
    // a row's entry, from its fields and from its archived fields
    let row_order_values: Vec<TokenStream> = order_idents.iter().map(|ident| quote! { &self.#ident }).collect();
    let row_order_encodes = order_encodes(decl, &row_order_values, &quote! { key });
    let archived_order_encodes: Vec<TokenStream> = decl
        .order
        .iter()
        .map(|(ident, ty, dir)| match dir {
            OrderDir::Asc => quote! { <#ty as ::shoal::shared::traits::OrderedKey>::encode_archived(&row.#ident, key); },
            OrderDir::Desc => quote! { ::shoal::shared::traits::encode_archived_desc::<#ty>(&row.#ident, key); },
        })
        .collect();
    // a key's encoding from its tuple of values, the same bytes its row's encoding is, which each of the
    // table's queries names its key by (item 441)
    let values_place: Vec<TokenStream> = place_idents.iter().map(|ident| key_value(partition_fields, ident)).collect();
    let values_order: Vec<TokenStream> = order_idents.iter().map(|ident| key_value(partition_fields, ident)).collect();
    let values_order_encodes = order_encodes(decl, &values_order, &quote! { key });
    // a cover as an update would leave it: each covered field an update sets taken from the update
    let updates: Vec<&Ident> = update_fields.iter().map(|(ident, _)| ident).collect();
    let updated_covers: Vec<TokenStream> = decl
        .cover
        .iter()
        .map(|(ident, ty)| {
            if updates.contains(&ident) {
                quote! {
                    match &update.#ident {
                        Some(value) => <#ty as ::shoal::shared::traits::CoverValue>::encode_cover(value, cover),
                        None => <#ty as ::shoal::shared::traits::CoverValue>::encode_cover(&self.#ident, cover),
                    }
                }
            } else {
                quote! { <#ty as ::shoal::shared::traits::CoverValue>::encode_cover(&self.#ident, cover); }
            }
        })
        .collect();
    let updated_covers_archived: Vec<TokenStream> = decl
        .cover
        .iter()
        .map(|(ident, ty)| {
            if updates.contains(&ident) {
                quote! {
                    match &update.#ident {
                        Some(value) => <#ty as ::shoal::shared::traits::CoverValue>::encode_cover(value, cover),
                        None => <#ty as ::shoal::shared::traits::CoverValue>::encode_cover_archived(&row.#ident, cover),
                    }
                }
            } else {
                quote! { <#ty as ::shoal::shared::traits::CoverValue>::encode_cover_archived(&row.#ident, cover); }
            }
        })
        .collect();
    // the docs of each generated type
    let placement_doc = format!("The placement fields of a `{name}`, which an ordered scan of it names");
    let order_doc = format!("The order fields of a `{name}`, which bound an ordered scan of it");
    let entry_doc = format!("An entry of a `{name}`'s order index: its placement, order and covered fields");
    stream.extend(quote! {
        #[doc = #placement_doc]
        #[derive(Debug, Clone, PartialEq)]
        pub struct #placement_name {
            #(
                #[doc = "A placement field"]
                pub #place_idents: #place_types,
            )*
        }

        #[doc = #order_doc]
        #[derive(Debug, Clone, PartialEq)]
        pub struct #order_name {
            #(
                #[doc = "An order field"]
                pub #order_idents: #order_types,
            )*
        }

        #[doc = #entry_doc]
        #[derive(Debug, Clone, PartialEq)]
        pub struct #entry_name {
            #(
                #[doc = "A placement field"]
                pub #place_idents: #place_types,
            )*
            #(
                #[doc = "An order field"]
                pub #order_idents: #order_types,
            )*
            #(
                #[doc = "A covered field"]
                pub #cover_idents: #cover_types,
            )*
        }

        #[automatically_derived]
        impl ::shoal::shared::order::OrderedTable for #name {
            type Placement = #placement_name;
            type Order = #order_name;
            type Entry = #entry_name;

            const SPREAD: u32 = #spread;

            fn placement_hash(placement: &Self::Placement, bucket: u32) -> u64 {
                use ::std::hash::Hasher;
                // the placement fields hashed as a partition key hashes them, then the bucket under a spread
                let mut place = ::shoal::gxhash::GxHasher::default();
                #(#placement_hash_stmts)*
                #bucket_stmt
                place.finish()
            }

            fn encode_placement(placement: &Self::Placement, out: &mut ::std::vec::Vec<u8>) {
                // each placement field's encoding, ascending
                #(::shoal::shared::traits::OrderedKey::encode_ordered(#placement_values, out);)*
            }

            fn encode_order(order: &Self::Order, out: &mut ::std::vec::Vec<u8>) {
                // each order field's encoding, a descending one inverted
                #(#order_struct_encodes)*
            }

            fn decode_entry(
                __shoal_encoding: &[u8],
                __shoal_cover: &[u8],
            ) -> ::std::result::Result<Self::Entry, ::shoal::shared::traits::OrderedKeyError> {
                // every placement field ascending, then every order field its own way, the reader and the
                // cover named apart from any field, which a local of each field's name would shadow
                // (Resolved #440)
                let mut __shoal_reader = ::shoal::shared::traits::OrderedReader::new(__shoal_encoding);
                #(
                    let #place_idents = <#place_types as ::shoal::shared::traits::OrderedKey>::decode_ordered(&mut __shoal_reader)?;
                )*
                #(
                    __shoal_reader.set_desc(#order_desc);
                    let #order_idents = <#order_types as ::shoal::shared::traits::OrderedKey>::decode_ordered(&mut __shoal_reader)?;
                )*
                // an encoding is its fields and nothing past them
                if !__shoal_reader.rest().is_empty() {
                    return Err(::shoal::shared::traits::OrderedKeyError("an entry's encoding has bytes past its fields"));
                }
                // and every covered field, nothing past them either
                let mut __shoal_cover = __shoal_cover;
                #(
                    let #cover_idents = <#cover_types as ::shoal::shared::traits::CoverValue>::decode_cover(&mut __shoal_cover)?;
                )*
                if !__shoal_cover.is_empty() {
                    return Err(::shoal::shared::traits::OrderedKeyError("an entry's cover has bytes past its fields"));
                }
                Ok(#entry_name {
                    #(#place_idents,)*
                    #(#order_idents,)*
                    #(#cover_idents,)*
                })
            }

            fn entry_placement(entry: &Self::Entry) -> Self::Placement {
                // the entry's placement fields, as a placement value
                #placement_name {
                    #(#place_idents: ::std::clone::Clone::clone(&entry.#place_idents),)*
                }
            }

            fn shql_bind(
                ordered: &::shoal::shared::queries::parser::ParsedOrdered,
                query: &str,
            ) -> ::std::result::Result<
                (Self::Placement, ::std::option::Option<Self::Order>, ::std::option::Option<Self::Order>),
                ::shoal::client::ShqlParseError,
            > {
                use ::shoal::shared::queries::parser::ParsedOrdered;
                // a field a clause has to name, and refuses by name when it is left out
                let missing = |keyword: &str, field: &str| {
                    ::shoal::client::ShqlParseError::new(
                        format!("{keyword} names every one of its fields: '{field}' is left out"),
                        0,
                        query.len(),
                        query,
                    )
                };
                // UNDER names the placement fields alone, every one of them
                ParsedOrdered::only(&ordered.under, &[#(#place_strs),*], "a placement field", query)?;
                let placement = #placement_name {
                    #(
                        #place_idents: ParsedOrdered::value_of::<#place_types>(&ordered.under, #place_strs, query)?
                            .ok_or_else(|| missing("UNDER", #place_strs))?,
                    )*
                };
                // FROM and TO name the order fields alone, every one of them where either names any
                let bound = |clauses: &[::shoal::shared::queries::parser::WhereClause], keyword: &str| {
                    if clauses.is_empty() {
                        return ::std::result::Result::Ok(::std::option::Option::None);
                    }
                    ParsedOrdered::only(clauses, &[#(#order_strs),*], "an order field", query)?;
                    ::std::result::Result::Ok(::std::option::Option::Some(#order_name {
                        #(
                            #order_idents: ParsedOrdered::value_of::<#order_types>(clauses, #order_strs, query)?
                                .ok_or_else(|| missing(keyword, #order_strs))?,
                        )*
                    }))
                };
                let from = bound(&ordered.from, "FROM")?;
                let to = bound(&ordered.to, "TO")?;
                ::std::result::Result::Ok((placement, from, to))
            }

            fn entry_headers() -> ::std::vec::Vec<&'static str> {
                // the placement fields, the order fields, then the covered fields
                ::std::vec![#(#place_strs,)* #(#order_strs,)* #(#cover_strs,)*]
            }

            fn entry_values(entry: &Self::Entry) -> ::std::vec::Vec<::std::string::String> {
                // each field as a row's are shown
                ::std::vec![
                    #(format!("{:?}", entry.#place_idents),)*
                    #(format!("{:?}", entry.#order_idents),)*
                    #(format!("{:?}", entry.#cover_idents),)*
                ]
            }
        }
    });
    // a declared row names its key by its order encoding, from its key's values, its row and its archived row
    // alike, which every query of it carries beside its identity (items 441 and 453)
    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::shared::key_names::KeyNaming for #name {
            fn encode_key(
                values: &<Self as ::shoal::shared::traits::PartitionKeySupport>::PartitionKey,
                id: u64,
                key: &mut ::std::vec::Vec<u8>,
            ) {
                // the key's encoding as its row's is written, whatever its length: the node holds a write's
                // name to an encoding's bound
                ::shoal::shared::order::start_encoding(id, key);
                #(::shoal::shared::traits::OrderedKey::encode_ordered(#values_place, key);)*
                #(#values_order_encodes)*
            }

            fn key_name(&self, id: u64, key: &mut ::std::vec::Vec<u8>) {
                // the row's order encoding
                <Self as ::shoal::shared::traits::ShoalUnsortedTable>::order_key(self, id, key);
            }

            fn key_name_archived(
                row: &<Self as ::shoal::rkyv::Archive>::Archived,
                id: u64,
                key: &mut ::std::vec::Vec<u8>,
            ) {
                // the same bytes, read where the row lies archived
                <Self as ::shoal::shared::traits::ShoalUnsortedTable>::order_key_archived(row, id, key);
            }
        }
    });
    // the items a declared row's ShoalUnsortedTable impl gains
    quote! {
        const DECLARED_ORDER: bool = true;

        type KeyNames = ::shoal::shared::key_names::KeyEncodings;

        fn order_key(&self, id: u64, key: &mut ::std::vec::Vec<u8>) -> bool {
            // the tablet's bytes, the placement fields' encodings, then the order fields'
            ::shoal::shared::order::start_encoding(id, key);
            #(::shoal::shared::traits::OrderedKey::encode_ordered(&self.#place_idents, key);)*
            #(#row_order_encodes)*
            true
        }

        fn order_key_archived(
            row: &<Self as ::shoal::rkyv::Archive>::Archived,
            id: u64,
            key: &mut ::std::vec::Vec<u8>,
        ) -> bool {
            // the same bytes, read where the row lies archived
            ::shoal::shared::order::start_encoding(id, key);
            #(<#place_types as ::shoal::shared::traits::OrderedKey>::encode_archived(&row.#place_idents, key);)*
            #(#archived_order_encodes)*
            true
        }

        fn shql_ordered(
            parsed: &::shoal::shared::queries::parser::ParsedScan,
            query: &str,
        ) -> ::std::result::Result<::shoal::shared::queries::ShqlOrdered, ::shoal::client::ShqlParseError> {
            // bound to this table's declaration (F169)
            ::shoal::shared::queries::ShqlOrdered::bind::<Self>(parsed, query)
        }

        fn order_entry(
            &self,
            id: u64,
            key: &mut ::std::vec::Vec<u8>,
            cover: &mut ::std::vec::Vec<u8>,
        ) -> ::std::result::Result<bool, ::shoal::shared::order::OrderEntryError> {
            // the key's encoding, held to its bound
            <Self as ::shoal::shared::traits::ShoalUnsortedTable>::order_key(self, id, key);
            if key.len() > ::shoal::shared::order::MAX_ORDER_KEY {
                return Err(::shoal::shared::order::OrderEntryError::KeyTooLong(key.len()));
            }
            // and the covered fields' bytes
            cover.clear();
            #(::shoal::shared::traits::CoverValue::encode_cover(&self.#cover_idents, cover);)*
            if cover.len() > ::shoal::shared::order::MAX_ORDER_COVER {
                return Err(::shoal::shared::order::OrderEntryError::CoverTooLong(cover.len()));
            }
            Ok(true)
        }

        fn order_entry_archived(
            row: &<Self as ::shoal::rkyv::Archive>::Archived,
            id: u64,
            key: &mut ::std::vec::Vec<u8>,
            cover: &mut ::std::vec::Vec<u8>,
        ) -> ::std::result::Result<bool, ::shoal::shared::order::OrderEntryError> {
            // the same bytes, read where the row lies archived, held to their bound
            <Self as ::shoal::shared::traits::ShoalUnsortedTable>::order_key_archived(row, id, key);
            if key.len() > ::shoal::shared::order::MAX_ORDER_KEY {
                return Err(::shoal::shared::order::OrderEntryError::KeyTooLong(key.len()));
            }
            cover.clear();
            #(<#cover_types as ::shoal::shared::traits::CoverValue>::encode_cover_archived(&row.#cover_idents, cover);)*
            if cover.len() > ::shoal::shared::order::MAX_ORDER_COVER {
                return Err(::shoal::shared::order::OrderEntryError::CoverTooLong(cover.len()));
            }
            Ok(true)
        }

        fn order_cover_updated(
            &self,
            update: &<Self as ::shoal::shared::traits::ShoalTableSupport>::UpdateData,
            cover: &mut ::std::vec::Vec<u8>,
        ) -> ::std::result::Result<bool, ::shoal::shared::order::OrderEntryError> {
            // each covered field as the update would leave it
            cover.clear();
            #(#updated_covers)*
            if cover.len() > ::shoal::shared::order::MAX_ORDER_COVER {
                return Err(::shoal::shared::order::OrderEntryError::CoverTooLong(cover.len()));
            }
            Ok(true)
        }

        fn order_cover_updated_archived(
            row: &<Self as ::shoal::rkyv::Archive>::Archived,
            update: &<Self as ::shoal::shared::traits::ShoalTableSupport>::UpdateData,
            cover: &mut ::std::vec::Vec<u8>,
        ) -> ::std::result::Result<bool, ::shoal::shared::order::OrderEntryError> {
            // each covered field as the update would leave it, the rest read where the row lies
            cover.clear();
            #(#updated_covers_archived)*
            if cover.len() > ::shoal::shared::order::MAX_ORDER_COVER {
                return Err(::shoal::shared::order::OrderEntryError::CoverTooLong(cover.len()));
            }
            Ok(true)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{judge, FieldRoles, OrderDir};
    use syn::parse_quote;

    /// A field of some roles, of type `u64`
    ///
    /// # Arguments
    ///
    /// * `name` - The field's name
    /// * `partition` - Whether it is a partition field
    /// * `place` - Whether it places
    /// * `order` - Whether, and which way, it orders
    fn field(name: &str, partition: bool, place: bool, order: Option<OrderDir>) -> FieldRoles {
        FieldRoles {
            ident: syn::Ident::new(name, proc_macro2::Span::call_site()),
            ty: parse_quote!(u64),
            partition,
            place,
            order,
            cover: false,
            update: false,
            sort: false,
            filter: false,
            aggregate: false,
        }
    }

    /// W8's telemetry row: a sensor that places and a day that orders
    fn reading() -> Vec<FieldRoles> {
        vec![
            field("sensor", true, true, None),
            field("day", true, false, Some(OrderDir::Asc)),
            field("value", false, false, None),
        ]
    }

    /// Judge a row's fields, refused or not, and the refusal's words
    ///
    /// # Arguments
    ///
    /// * `fields` - The fields
    /// * `spread` - The spread named, if any
    /// * `sorted` - Whether the table is sorted
    fn refusal(fields: &[FieldRoles], spread: Option<u32>, sorted: bool) -> Option<String> {
        let name: syn::Ident = parse_quote!(Reading);
        judge(&name, fields, spread, sorted).err().map(|error| error.to_string())
    }

    /// A declared order that names no spread is refused by name where it is declared, and
    /// `spread = 1` named is not; each other rule is refused by name too
    #[test]
    fn a_declaration_without_a_spread_is_refused() {
        // no spread, refused by name, and one of one or of a power of two kept
        let missing = refusal(&reading(), None, false).expect("a declaration with no spread is refused");
        assert!(missing.contains("names no spread"), "{missing}");
        assert!(refusal(&reading(), Some(1), false).is_none());
        assert!(refusal(&reading(), Some(4096), false).is_none());
        // a spread that is no power of two, none, or past every tablet
        for spread in [0, 3, 8192] {
            let refused = refusal(&reading(), Some(spread), false).expect("a bad spread is refused");
            assert!(refused.contains("power of two"), "{refused}");
        }
        // a sorted table, and a spread with nothing else declared on one
        assert!(refusal(&reading(), Some(1), true).expect("a sorted table").contains("sorted table"));
        let plain = vec![field("id", true, false, None)];
        assert!(refusal(&plain, Some(1), true).expect("a spread on a sorted table").contains("sorted table"));
        // a spread on a table that declares nothing else names a partition field that neither places
        // nor orders, and a row of no partition field at all no placement field
        assert!(refusal(&plain, Some(1), false).expect("a spread alone").contains("neither places"));
        let keyless = vec![field("value", false, false, None)];
        assert!(refusal(&keyless, Some(1), false).expect("no partition field").contains("no placement field"));
        // a placement field that does not lead, a partition field that neither places nor orders
        let late = vec![field("day", true, false, Some(OrderDir::Asc)), field("sensor", true, true, None)];
        assert!(refusal(&late, Some(1), false).expect("a late placement").contains("lead"));
        let idle = vec![field("sensor", true, true, None), field("day", true, false, None)];
        assert!(refusal(&idle, Some(1), false).expect("an idle partition field").contains("neither places"));
        // no order field, a place or order on a field that keys nothing, both at once
        let unordered = vec![field("sensor", true, true, None)];
        assert!(refusal(&unordered, Some(1), false).expect("no order field").contains("no order field"));
        let stray = vec![field("sensor", true, true, None), field("day", false, false, Some(OrderDir::Asc))];
        assert!(refusal(&stray, Some(1), false).expect("an order on no partition field").contains("no partition field"));
        let both = vec![field("sensor", true, true, Some(OrderDir::Asc)), field("day", true, false, Some(OrderDir::Asc))];
        assert!(refusal(&both, Some(1), false).expect("both roles").contains("both place and order"));
        // a cover on a partition field, and an update of a placing one
        let mut covered = reading();
        covered[1].cover = true;
        assert!(refusal(&covered, Some(1), false).expect("a covered partition field").contains("partition field"));
        let mut updated = reading();
        updated[0].update = true;
        assert!(refusal(&updated, Some(1), false).expect("an updated placement").contains("update"));
        // and a row that declares nothing is judged to declare nothing
        let name: syn::Ident = parse_quote!(Movie);
        assert!(judge(&name, &plain, None, false).expect("no declaration").is_none());
    }

    /// A kept declaration holds its fields by role, in declaration order, and each one's role bits
    #[test]
    fn a_declaration_keeps_its_fields_by_role() {
        let name: syn::Ident = parse_quote!(Reading);
        let mut fields = reading();
        fields[1].order = Some(OrderDir::Desc);
        fields[2].cover = true;
        let decl = judge(&name, &fields, Some(4), false).expect("kept").expect("declared");
        assert_eq!(decl.place.len(), 1);
        assert_eq!(decl.order.len(), 1);
        assert_eq!(decl.cover.len(), 1);
        assert_eq!(decl.spread, 4);
        // the role bits: placing, ordering descending, covered
        assert_eq!(decl.role_bits("sensor"), 1 << 4);
        assert_eq!(decl.role_bits("day"), (1 << 5) | (1 << 6));
        assert_eq!(decl.role_bits("value"), 1 << 7);
    }
}
