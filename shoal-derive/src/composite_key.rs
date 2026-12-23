//! Generate how a key of several fields is read from a SHQL query's where clauses
//!
//! No SHQL literal is a tuple, so a composite key is named a field at a time and built here, where
//! its fields' names and types are known. A partition key and a sort key are read the same way
//! (items 41 and 42), and differ only in what an error says and in what naming neither means.

use quote::{format_ident, quote};
use syn::Ident;

/// Which of a table's keys is being read
#[derive(Clone, Copy)]
pub enum Kind {
    /// The key a partition is located by
    Partition,
    /// The key a partition's rows are ordered by
    Sort,
}

/// Build the statements that read a composite key's values from a query's where clauses
///
/// They expect `conditions` and `query` in scope and leave `FIELDS`, the key's field names, and
/// `keys`: `None` if the query named no field of the key, else every pairing of the values it
/// named each field by, in declaration order with the last field innermost, counted against the
/// key's bound before any is built.
///
/// # Arguments
///
/// * `kind` - Which of the table's keys this is
/// * `fields` - The key's fields, in declaration order (ident, type)
pub fn read(kind: Kind, fields: &[(Ident, syn::Type)]) -> proc_macro2::TokenStream {
    // the parser's name for this key
    let kind = match kind {
        Kind::Partition => quote! { ::shoal::shared::queries::parser::KeyKind::Partition },
        Kind::Sort => quote! { ::shoal::shared::queries::parser::KeyKind::Sort },
    };
    // the fields' names, as a query types them and an error names them
    let names: Vec<String> = fields.iter().map(|(ident, _)| ident.to_string()).collect();
    // one list of points and one point for each field, in declaration order
    let points: Vec<Ident> = (0..fields.len())
        .map(|index| format_ident!("points_{}", index))
        .collect();
    let point: Vec<Ident> = (0..fields.len())
        .map(|index| format_ident!("point_{}", index))
        .collect();
    // read each field's clause as points of its own type
    let reads = fields.iter().enumerate().map(|(index, (_, ty))| {
        let points = &points[index];
        quote! {
            let #points = ::shoal::shared::queries::parser::composite_key_points::<#ty>(
                #kind,
                clauses[#index],
                FIELDS,
                query,
            )?;
        }
    });
    // the innermost step pushes one key built from a point of every field
    let mut cross = quote! {
        keys.push((#(::std::clone::Clone::clone(#point)),*));
    };
    // and each field wraps it in a loop over its points, the last field innermost
    for (points, point) in points.iter().zip(&point).rev() {
        cross = quote! {
            for #point in &#points {
                #cross
            }
        };
    }
    quote! {
        // the key's fields, in declaration order
        const FIELDS: &[&str] = &[#(#names),*];
        // find the clause naming each field, a key named in part refused
        let keys = match ::shoal::shared::queries::parser::composite_key_clauses(#kind, conditions, FIELDS, query)? {
            // no field of the key was named
            None => None,
            Some(clauses) => {
                // read each field's points, a range or a value its type cannot hold refused by name
                #(#reads)*
                // count the keys they name together, refused past the bound before any is built
                let count = ::shoal::shared::queries::parser::check_key_product(
                    #kind,
                    &[#(#points.len()),*],
                    FIELDS,
                    query,
                )?;
                // and cross them into every key they name together
                let mut keys = Vec::with_capacity(count);
                #cross
                Some(keys)
            }
        };
    }
}
