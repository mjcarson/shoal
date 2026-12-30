//! Generate a struct for this databases client

use quote::{format_ident, quote};
use syn::Ident;

use crate::schema::Schema;
use crate::tables::TableKinds;

/// Information about a table needed for code generation
struct TableInfo {
    /// The variant name in PascalCase
    variant_ident: Ident,
    /// The inner data type (e.g., Movie, MoviesByKeyword)
    inner_type: Ident,
    /// The kind of table (sorted or unsorted)
    kind: TableKinds,
}

/// Extract table information from a schema
///
/// # Arguments
///
/// * `schema` - The tables in this database
fn extract_table_info(schema: &Schema) -> Vec<TableInfo> {
    schema
        .tables
        .iter()
        .map(|table| TableInfo {
            variant_ident: table.row.clone(),
            inner_type: table.row.clone(),
            kind: table.kind,
        })
        .collect()
}

/// Add a client for this database
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `schema` - The tables and buckets in this database
pub fn add(stream: &mut proc_macro2::TokenStream, schema: &Schema) {
    // the database this client is for
    let struct_ident = &schema.db;
    // extract the info for all tables in this db
    let tables = extract_table_info(schema);
    // the projections each table declared, in table order
    let projections = &schema.projections();
    // every projection of every table, which each answer in a variant of their own
    let projected: Vec<&Ident> = projections.iter().flatten().collect();
    // build our new idents
    let client_ident = format_ident!("{}Client", struct_ident);
    let query_ident = format_ident!("{struct_ident}QueryKinds");
    let response_ident = format_ident!("{struct_ident}ResponseKinds");
    let archived_response_ident = format_ident!("Archived{struct_ident}ResponseKinds");
    let archived_query_ident = format_ident!("Archived{struct_ident}QueryKinds");
    // build our succeeded response arms
    let succeeded_arms = tables
        .iter()
        .map(|table| table.variant_ident.clone())
        // a projected get answers in a variant of its own, which reads the same way
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
            quote! {
                #archived_response_ident::#variant_ident(response)=> response.succeeded(opts),
            }
        });
    // build our kind arms
    let kind_arms = tables
        .iter()
        .map(|table| table.variant_ident.clone())
        // a projected get answers in a variant of its own, which reads the same way
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
            quote! {
                #archived_response_ident::#variant_ident(response)=> response.kind(),
            }
        });
    // build our get_exists arms
    let get_exists_arms = tables
        .iter()
        .map(|table| table.variant_ident.clone())
        // a projected get answers in a variant of its own, which reads the same way
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
            quote! {
                #archived_response_ident::#variant_ident(response)=> response.get_exists(),
            }
        });
    // build our get_total arms
    let get_total_arms = tables
        .iter()
        .map(|table| table.variant_ident.clone())
        // a projected get answers in a variant of its own, which reads the same way
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
            quote! {
                #archived_response_ident::#variant_ident(response)=> response.get_total(),
            }
        });
    // build the arms that ask a get's totals of its table instead of its rows
    let into_total_arms = tables.iter().map(|table| {
        let variant_ident = &table.variant_ident;
        quote! {
            #query_ident::#variant_ident(query) => Ok(#query_ident::#variant_ident(query.into_total(terms)?)),
        }
    });
    // build our error arms
    let error_arms = tables
        .iter()
        .map(|table| table.variant_ident.clone())
        // a projected get answers in a variant of its own, which reads the same way
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
            quote! {
                #archived_response_ident::#variant_ident(response)=> response.error(),
            }
        });
    // build the arms that read why a conditional write was refused
    let refusal_arms = tables
        .iter()
        .map(|table| table.variant_ident.clone())
        // a projected get is never refused, but every variant has to be matched
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
            quote! {
                #archived_response_ident::#variant_ident(response)=> response.refusal(),
            }
        });
    // build our table names ident
    let table_names_ident = format_ident!("{}TableNames", struct_ident);
    // build our query_table_name arms
    let query_table_name_arms = tables.iter().map(|table| {
        let variant_ident = &table.variant_ident;
        quote! {
            #query_ident::#variant_ident(_) => #table_names_ident::#variant_ident,
        }
    });
    // build our response_table_name arms
    let mut response_table_name_arms = Vec::with_capacity(tables.len() + projected.len());
    for (table, declared) in tables.iter().zip(projections) {
        let variant_ident = &table.variant_ident;
        // this tables own response, which holds whole rows
        response_table_name_arms.push(quote! {
            #archived_response_ident::#variant_ident(_) => #table_names_ident::#variant_ident,
        });
        // a projections rows came out of the table it projects, so it names that one
        for projection in declared {
            response_table_name_arms.push(quote! {
                #archived_response_ident::#projection(_) => #table_names_ident::#variant_ident,
            });
        }
    }
    // build our format_response arms
    let format_response_arms = tables
        .iter()
        .map(|table| table.inner_type.clone())
        // a projection prints the fields it named rather than every field of its row
        .chain(projected.iter().map(|projection| (*projection).clone()))
        .map(|variant_ident| {
        let archived_inner = format_ident!("Archived{}", variant_ident);
        quote! {
            #archived_response_ident::#variant_ident(response) => {
                match &response.data {
                    ::shoal::shared::responses::ArchivedResponseAction::Get(opt) => {
                        match opt {
                            ::shoal::rkyv::option::ArchivedOption::Some(rows) => {
                                let headers = <#archived_inner as ::shoal::shared::traits::TableRowFormat>::headers();
                                let values: Vec<Vec<String>> = rows.rows.iter().map(|row| {
                                    <#archived_inner as ::shoal::shared::traits::TableRowFormat>::row_values(row)
                                }).collect();
                                Some((headers, values))
                            }
                            ::shoal::rkyv::option::ArchivedOption::None => None,
                        }
                    }
                    // a query that failed has no rows to print, and printing it as an empty
                    // table would say it found nothing rather than that it did not run
                    ::shoal::shared::responses::ArchivedResponseAction::Error(_) => None,
                    _ => None,
                }
            }
        }
    });
    // build the name of each table as it must be typed in a query
    let table_name_strs: Vec<String> = tables
        .iter()
        .map(|table| table.inner_type.to_string())
        .collect();
    // build every projection name in this database paired with the table it projects
    let projection_name_pairs = tables
        .iter()
        .zip(projections)
        .flat_map(|(table, declared)| {
            let table_name_str = table.inner_type.to_string();
            declared.iter().map(move |projection| {
                let projection_str = projection.to_string();
                let table_name_str = table_name_str.clone();
                quote! { (#projection_str, #table_name_str) }
            })
        });
    // build our table_fields arms
    let table_fields_arms = tables.iter().map(|table| {
        let inner_type = &table.inner_type;
        let table_name_str = inner_type.to_string();
        quote! {
            #table_name_str => Some(<#inner_type as ::shoal::shared::traits::TableSchemaSupport>::fields()),
        }
    });
    // build our table_columns arms
    let table_columns_arms = tables.iter().map(|table| {
        let inner_type = &table.inner_type;
        let table_name_str = inner_type.to_string();
        quote! {
            #table_name_str => Some(<#inner_type as ::shoal::shared::traits::TableSchemaSupport>::columns()),
        }
    });
    // build our table_field_validator arms
    let table_field_validator_arms = tables.iter().map(|table| {
        let inner_type = &table.inner_type;
        let table_name_str = inner_type.to_string();
        quote! {
            #table_name_str => <#inner_type as ::shoal::shared::traits::TableSchemaSupport>::get_field_validator(field),
        }
    });
    // build the parse arms refusing each table a bucket generated, by name
    //
    // the table is real and the server serves it, so it is named here rather than left to fall
    // through to "unknown table": a client is told it exists and that its bucket is the way in
    let generated_parse_arms = schema.generated().map(|table| {
        let table_name_str = table.row.to_string();
        let bucket = table
            .bucket
            .as_ref()
            .map(Ident::to_string)
            .unwrap_or_default();
        quote! {
            #table_name_str => Err(::shoal::client::ShqlParseError::new(
                format!(
                    "'{}' is a table bucket {} generated, which no query reaches; it is reached \
                     through the bucket alone",
                    #table_name_str,
                    #bucket,
                ),
                parsed.table_span.0,
                parsed.table_span.1,
                query,
            )),
        }
    });
    // build the write arms for each table a client can write, whose derive reads the statement's fields
    let write_arms = tables
        .iter()
        .zip(&schema.tables)
        .filter(|(_, table)| table.bucket.is_none())
        .map(|(table, _)| {
            let inner_type = &table.inner_type;
            let table_name_str = inner_type.to_string();
            quote! {
                #table_name_str => Ok(match statement {
                    ::shoal::shared::queries::parser::ParsedWrite::Insert(insert) => {
                        <#inner_type>::shql_bind_insert(insert)?.into_query()
                    }
                    ::shoal::shared::queries::parser::ParsedWrite::Update(update) => {
                        <#inner_type>::shql_bind_update(update)?.into_query()
                    }
                    ::shoal::shared::queries::parser::ParsedWrite::Delete(delete) => {
                        <#inner_type>::shql_bind_delete(delete)?.into_query()
                    }
                }),
            }
        });
    // and refuse a bucket's tables by name, as a read of one is
    let generated_write_arms = schema.generated().map(|table| {
        let table_name_str = table.row.to_string();
        let bucket = table
            .bucket
            .as_ref()
            .map(Ident::to_string)
            .unwrap_or_default();
        let message = format!(
            "'{table_name_str}' is a table bucket {bucket} generated, which no query reaches; it is \
             reached through the bucket alone"
        );
        quote! {
            #table_name_str => Err(::shoal::shared::queries::parser::WriteError::new(#message, table.span)),
        }
    });
    // build the scan arms for each table a client can scan: a `SCAN` compares filter fields alone, and tests any
    // optional field for a value (F196)
    let scan_arms = tables
        .iter()
        .zip(projections)
        .zip(&schema.tables)
        .filter(|(_, table)| table.bucket.is_none())
        .map(|((table, declared), _)| {
        let inner_type = &table.inner_type;
        let archived_inner = format_ident!("Archived{}", inner_type);
        let table_name_str = inner_type.to_string();
        // the names of this table's projections, for refusing any other by
        let projection_strs: Vec<String> = declared.iter().map(ToString::to_string).collect();
        let projection_enum = format_ident!("{}Projection", inner_type);
        // what each projection's rows are handed out as: its variant, its columns and what reads its pages (F197)
        let projection_arms = declared.iter().map(|projection| {
            let projection_str = projection.to_string();
            let archived_projection = format_ident!("Archived{}", projection);
            quote! {
                #projection_str => (
                    #projection_enum::#projection,
                    <#archived_projection as ::shoal::shared::traits::TableRowFormat>::headers(),
                    ::shoal::shared::queries::shql_rows::<#projection>,
                ),
            }
        });
        quote! {
            #table_name_str => {
                // what its rows are handed out as, which every kind of row is read by a function of its own for
                type Read = fn(
                    ::shoal::rkyv::util::AlignedVec,
                    &::shoal::shared::protocol::scan::PageExpect<'_>,
                ) -> Result<Vec<Vec<String>>, ::shoal::client::Errors>;
                let (projection, headers, read): (_, _, Read) = match &parsed.projection {
                    // a projection named has to be one this table declared
                    Some(named) => match named.name.as_str() {
                        #(#projection_arms)*
                        _ => {
                            return Err(::shoal::shared::queries::parser::refused_projection(
                                named,
                                #table_name_str,
                                &[#(#projection_strs),*],
                                query,
                            ));
                        }
                    },
                    // and none asks for every field of each row
                    None => (
                        #projection_enum::Full,
                        <#archived_inner as ::shoal::shared::traits::TableRowFormat>::headers(),
                        ::shoal::shared::queries::shql_rows::<#inner_type>,
                    ),
                };
                // whether a field has a value is asked of any optional one, whatever its role
                let (nulls, conditions) = ::shoal::shared::queries::NullTests::bind::<#inner_type>(
                    #table_name_str,
                    &parsed.conditions,
                    query,
                )?;
                for condition in &conditions {
                    // the field is one a where clause may name, or is refused by its role
                    let role = <#inner_type as ::shoal::shared::traits::TableSchemaSupport>::get_field_role(&condition.field)
                        .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                            ::shoal::shared::queries::parser::refused_field::<#inner_type>(
                                #table_name_str,
                                &condition.field,
                                &[::shoal::shared::queries::parser::FieldRole::Filter],
                            ),
                            condition.field_start,
                            condition.field_end,
                            query,
                        ).with_fix(::shoal::shared::queries::parser::rename_field::<#inner_type>(
                            &condition.field,
                            (condition.field_start, condition.field_end),
                            &[::shoal::shared::queries::parser::FieldRole::Filter],
                        )))?;
                    // and is a filter's: a key named is a get, never a scan
                    if role != ::shoal::shared::queries::parser::FieldRole::Filter {
                        return Err(::shoal::client::ShqlParseError::new(
                            format!(
                                "'{}' is not a filter field of {}: a SCAN reads its table whole and compares \
                                 filter fields only. To read by a key, SELECT",
                                condition.field,
                                #table_name_str,
                            ),
                            condition.field_start,
                            condition.field_end,
                            query,
                        ));
                    }
                    // each value is one the field can hold
                    let validator = <#inner_type as ::shoal::shared::traits::TableSchemaSupport>::get_field_validator(&condition.field)
                        .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                            format!("No validator for field '{}'", condition.field),
                            condition.field_start,
                            condition.field_end,
                            query,
                        ))?;
                    for found in condition.values() {
                        validator(&found.value).map_err(|err| {
                            ::shoal::client::ShqlParseError::new(
                                format!("Type mismatch for field '{}': {}", condition.field, err),
                                found.start,
                                found.end,
                                query,
                            )
                        })?;
                    }
                }
                // the scan's spec: the filter its conditions name, and the fields of each row it hands out
                let spec = ::shoal::shared::queries::ScanSpec::<#inner_type> {
                    filters: <#inner_type>::shql_build_filters(&conditions, query)?,
                    projection,
                };
                let spec = <::shoal::shared::queries::ScanSpec<#inner_type> as ::shoal::shared::traits::RkyvSupport>::serialize(&spec)
                    .map_err(|error| ::shoal::client::ShqlParseError::new(
                        format!("This scan's filter could not be archived: {}", error),
                        0,
                        query.len(),
                        query,
                    ))?;
                // and its null tests after it, if it has any
                let spec = nulls.follow(&spec);
                // the aggregate it asks instead of rows, its fields the table's own that aggregate (F156), or
                // are counted or grouped by (F191)
                let aggregate = if parsed.aggregates.is_empty() {
                    None
                } else {
                    Some(::shoal::shared::queries::ShqlAggregate::bind::<#inner_type>(
                        &parsed.aggregates,
                        &parsed.group_by,
                        query,
                    )?)
                };
                Ok(::shoal::shared::queries::ShqlScan {
                    table: ::shoal::shared::identity::TableId::of(#table_name_str),
                    table_name: #table_name_str,
                    headers,
                    spec,
                    limit: parsed.limit.map(|limit| limit as u64),
                    read,
                    aggregate,
                })
            }
        }
    }).collect::<Vec<_>>();
    // the arms binding an ordered SCAN of each unsorted table, which its declaration binds or refuses (F169)
    let ordered_arms = tables
        .iter()
        .zip(&schema.tables)
        .filter(|(_, table)| table.bucket.is_none() && matches!(table.kind, crate::tables::TableKinds::Unsorted))
        .map(|(table, _)| {
            let inner_type = &table.inner_type;
            let table_name_str = inner_type.to_string();
            quote! {
                #table_name_str => <#inner_type as ::shoal::shared::traits::ShoalUnsortedTable>::shql_ordered(&parsed, query),
            }
        })
        .collect::<Vec<_>>();
    // and the arms refusing a scan of each table a bucket generated, by name
    let generated_scan_arms = schema.generated().map(|table| {
        let table_name_str = table.row.to_string();
        let bucket = table
            .bucket
            .as_ref()
            .map(Ident::to_string)
            .unwrap_or_default();
        quote! {
            #table_name_str => Err(::shoal::client::ShqlParseError::new(
                format!(
                    "'{}' is a table bucket {} generated, which no scan reaches; it is reached \
                     through the bucket alone",
                    #table_name_str,
                    #bucket,
                ),
                parsed.table_span.0,
                parsed.table_span.1,
                query,
            )),
        }
    }).collect::<Vec<_>>();
    // build our parse arms for each table a client can query
    let parse_arms = tables
        .iter()
        .zip(projections)
        .zip(&schema.tables)
        .filter(|(_, table)| table.bucket.is_none())
        .map(|((table, declared), _)| {
        let variant_ident = &table.variant_ident;
        let inner_type = &table.inner_type;
        // build the name of this tables projection enum
        let projection_enum = format_ident!("{}Projection", inner_type);
        // the name of this table as it must be typed in a query
        let table_name_str_for_projection = inner_type.to_string();
        // build one arm per projection this table declared, matched on by name
        let projection_arms = declared.iter().map(|projection| {
            let projection_str = projection.to_string();
            quote! {
                #projection_str => #projection_enum::#projection,
            }
        });
        // name every projection this table has, so a wrong one can say what the right ones are
        let projection_strs: Vec<String> =
            declared.iter().map(|projection| projection.to_string()).collect();
        // Build the projection binding every parse arm needs
        //
        // a projection is a named type rather than a column list, so the name a query wrote
        // has to be one this table declared. a projection of another table is rejected here
        // rather than answered with rows from a table the query never named
        let bind_projection = quote! {
            let projection = match &parsed.projection {
                // this query named a projection, so it has to be one of ours
                Some(named) => match named.name.as_str() {
                    #(#projection_arms)*
                    _ => {
                        return Err(::shoal::shared::queries::parser::refused_projection(
                            named,
                            #table_name_str_for_projection,
                            &[#(#projection_strs),*],
                            query,
                        ));
                    }
                },
                // a query that wrote a star asked for every field of every row
                None => #projection_enum::Full,
            };
        };
        // The table name string to match against (the struct name)
        let table_name_str = inner_type.to_string();
        // Build the get struct name
        let get_ident = format_ident!("{}Get", inner_type);
        // Build the type check every parse arm starts with
        //
        // a condition may name several values, and each of them has to be one this field can
        // actually hold, so the check runs per value rather than per condition
        let check_conditions = quote! {
            // whether a field has a value is a scan's to ask, which is offered where this can be one (F196)
            ::shoal::shared::queries::NullTests::refuse(&parsed.conditions, query)
                .map_err(|error| ::shoal::shared::queries::parser::offer_scan::<Self>(error, query))?;
            for condition in &parsed.conditions {
                // Validate a where clause may name this field, refusing it by its role if not
                let _role = <#inner_type as ::shoal::shared::traits::TableSchemaSupport>::get_field_role(&condition.field)
                    .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                        ::shoal::shared::queries::parser::refused_field::<#inner_type>(
                            #table_name_str,
                            &condition.field,
                            &[
                                ::shoal::shared::queries::parser::FieldRole::Partition,
                                ::shoal::shared::queries::parser::FieldRole::Sort,
                                ::shoal::shared::queries::parser::FieldRole::Filter,
                            ],
                        ),
                        condition.field_start,
                        condition.field_end,
                        query,
                    ).with_fix(::shoal::shared::queries::parser::rename_field::<#inner_type>(
                        &condition.field,
                        (condition.field_start, condition.field_end),
                        &[
                            ::shoal::shared::queries::parser::FieldRole::Partition,
                            ::shoal::shared::queries::parser::FieldRole::Sort,
                            ::shoal::shared::queries::parser::FieldRole::Filter,
                        ],
                    )))?;
                // Validate field type
                let validator = <#inner_type as ::shoal::shared::traits::TableSchemaSupport>::get_field_validator(&condition.field)
                    .ok_or_else(|| ::shoal::client::ShqlParseError::new(
                        format!("No validator for field '{}'", condition.field),
                        condition.field_start,
                        condition.field_end,
                        query,
                    ))?;
                for found in condition.values() {
                    validator(&found.value).map_err(|err| {
                        ::shoal::client::ShqlParseError::new(
                            format!("Type mismatch for field '{}': {}", condition.field, err),
                            found.start,
                            found.end,
                            query,
                        )
                    })?;
                }
            }
        };
        // Build the partition key extraction every parse arm needs
        //
        // only the table's derive knows its partition fields' names and types, so it reads them, a
        // composite key field by field (item 41)
        let partition_keys = quote! {
            let partition_keys = <#inner_type>::shql_build_partition_keys(&parsed.conditions, parsed.where_span, query)
                // a query that names no partition may be meant as a scan of its filters
                .map_err(|error| ::shoal::shared::queries::parser::offer_scan::<Self>(error, query))?;
        };

        match table.kind {
            TableKinds::Unsorted => {
                quote! {
                    #table_name_str => {
                        // Type check every condition against this table's schema
                        #check_conditions
                        // Extract the partition keys, which every query has to constrain
                        #partition_keys
                        // Work out which of each rows fields this query asked for
                        #bind_projection
                        // Build the Get query
                        let mut get_query = #get_ident::new(partition_keys.clone());
                        if let Some(limit) = parsed.limit {
                            get_query.limit = Some(limit);
                        }
                        // Build any filters named by the where conditions
                        get_query.filters = <#inner_type>::shql_build_filters(&parsed.conditions, query)?;
                        // Hash each partition key into the key of the partition holding it
                        let partition_key_hashes: Vec<u64> = partition_keys.iter()
                            .map(|pk| <#inner_type as ::shoal::shared::traits::PartitionKeySupport>::get_partition_key_from_values(pk))
                            .collect();
                        // and name each key beside it, as a typed get does (items 441 and 453)
                        let names = ::shoal::shared::key_names::name_keys::<#inner_type>(
                            partition_keys.iter().zip(partition_key_hashes.iter().copied()),
                        );
                        // Wrap in UnsortedQuery::Get and then in QueryKinds
                        let unsorted_query = ::shoal::shared::queries::UnsortedQuery::Get(
                            ::shoal::shared::queries::UnsortedGet {
                                partition_keys: partition_key_hashes,
                                filters: get_query.filters.map(::std::sync::Arc::new),
                                limit: get_query.limit,
                                projection,
                                names,
                            }
                        );
                        Ok(#query_ident::#variant_ident(unsorted_query))
                    }
                }
            }
            TableKinds::Sorted => {
                quote! {
                    #table_name_str => {
                        // Type check every condition against this table's schema
                        #check_conditions
                        // Extract the partition keys, which every query has to constrain
                        #partition_keys
                        // Work out which of each rows fields this query asked for
                        #bind_projection
                        // Work out which rows of each partition this query selected
                        //
                        // only the table's derive knows its sort fields' names and types, so it
                        // reads them, a composite key field by field (item 42), and a query
                        // naming none of them selects every row
                        let sort_select = <#inner_type>::shql_build_sort_select(&parsed.conditions, query)?;
                        // Build the Get query
                        let mut get_query = #get_ident::new(partition_keys.clone());
                        get_query.sort_select = sort_select;
                        if let Some(limit) = parsed.limit {
                            get_query.limit = Some(limit);
                        }
                        // Build any filters named by the where conditions
                        get_query.filters = <#inner_type>::shql_build_filters(&parsed.conditions, query)?;
                        // Hash each partition key into the key of the partition holding it
                        let partition_key_hashes: Vec<u64> = partition_keys.iter()
                            .map(|pk| <#inner_type as ::shoal::shared::traits::PartitionKeySupport>::get_partition_key_from_values(pk))
                            .collect();
                        // and name each key beside it, as a typed get does (item 453)
                        let names = ::shoal::shared::key_names::name_keys::<#inner_type>(
                            partition_keys.iter().zip(partition_key_hashes.iter().copied()),
                        );
                        // Wrap in SortedQuery::Get and then in QueryKinds
                        let sorted_query = ::shoal::shared::queries::SortedQuery::Get(
                            ::shoal::shared::queries::SortedGet {
                                partition_keys: partition_key_hashes,
                                sort_select: get_query.sort_select,
                                filters: get_query.filters.map(::std::sync::Arc::new),
                                limit: get_query.limit,
                                projection,
                                names,
                            }
                        );
                        Ok(#query_ident::#variant_ident(sorted_query))
                    }
                }
            }
        }
    });
    // build the arms that bind a SELECT's aggregates to each table a client can query (F195)
    let total_arms = tables
        .iter()
        .zip(&schema.tables)
        .filter(|(_, table)| table.bucket.is_none())
        .map(|(table, _)| {
            let inner_type = &table.inner_type;
            let table_name_str = inner_type.to_string();
            quote! {
                #table_name_str => Ok((
                    #table_name_str,
                    ::shoal::shared::queries::ShqlAggregate::bind_total::<#inner_type>(&parsed.aggregates, query)?,
                )),
            }
        });
    // fold every table, projection and row of this database into one constant
    //
    // this is what the two peers compare when a connection opens, so it has to move whenever
    // anything that can reach the wire moves
    let schema_fingerprint = crate::traits::fingerprint::db_expr(schema);
    // and the same walk without the protocol version, which is what two nodes compare
    let schema_id = crate::traits::fingerprint::db_structural_expr(schema);
    // the same two walks with the hash kept after every field, which an append is judged by
    let schema_lineage = crate::traits::fingerprint::lineage_expr(schema, false);
    let fingerprint_lineage = crate::traits::fingerprint::lineage_expr(schema, true);
    // and each table's own fingerprint, which what one table's copies hold is judged by
    let table_fingerprints = crate::traits::fingerprint::tables_expr(schema);
    // build our archived_query_table arms, one per table, from the archived query enum
    let archived_query_table_arms = tables.iter().map(|table| {
        let variant_ident = &table.variant_ident;
        quote! {
            #archived_query_ident::#variant_ident(_) => #table_names_ident::#variant_ident,
        }
    });
    // build our failed arms, one per table, answering in that table's own response variant
    let failed_arms = tables.iter().map(|table| {
        let variant_ident = &table.variant_ident;
        quote! {
            #table_names_ident::#variant_ident => #response_ident::#variant_ident(
                ::shoal::shared::responses::Response {
                    id,
                    index,
                    data: ::shoal::shared::responses::ResponseAction::Error(error),
                    end,
                },
            ),
        }
    });
    // the tables a client can query, which are the only ones a benchmark can load or drive
    let queried: Vec<&TableInfo> = tables
        .iter()
        .zip(&schema.tables)
        .filter(|(_, table)| table.bucket.is_none())
        .map(|(table, _)| table)
        .collect();
    // build each table's name paired with whether it opted in to datasets
    let dataset_flags = queried.iter().map(|table| {
        let inner_type = &table.inner_type;
        let table_name_str = inner_type.to_string();
        quote! {
            (#table_name_str, <#inner_type as ::shoal::shared::dataset::DatasetTable<#query_ident>>::DATASET),
        }
    });
    // build the dispatch from a table's name to its row type
    let dataset_visit_arms = queried.iter().map(|table| {
        let inner_type = &table.inner_type;
        let table_name_str = inner_type.to_string();
        quote! {
            #table_name_str => <#inner_type as ::shoal::shared::dataset::DatasetTable<#query_ident>>::accept(visitor),
        }
    });
    // every table a bucket generated, paired with the bucket that generated it
    let generated_pairs = schema.generated().map(|table| {
        let table_name_str = table.row.to_string();
        let bucket = table
            .bucket
            .as_ref()
            .map(Ident::to_string)
            .unwrap_or_default();
        quote! { (#table_name_str, #bucket) }
    });
    // the name of every bucket, in declaration order
    let bucket_name_strs: Vec<String> = schema
        .buckets
        .iter()
        .map(|bucket| bucket.marker.to_string())
        .collect();
    // whether there is a bucket at all, which compiles the front door's check away when not
    let has_buckets = !schema.buckets.is_empty();
    // the object layer's queries of each bucket, found by its identity; a schema with no bucket
    // keeps the trait's default, which finds none
    let object_queries = if has_buckets {
        let markers: Vec<_> = schema.buckets.iter().map(|bucket| &bucket.marker).collect();
        let names: Vec<String> = markers.iter().map(ToString::to_string).collect();
        quote! {
            /// Get the queries the object layer runs on a bucket's object table, by its identity
            ///
            /// # Arguments
            ///
            /// * `bucket` - The bucket's identity
            fn object_queries(
                bucket: ::shoal::shared::identity::BucketId,
            ) -> ::std::option::Option<&'static dyn ::shoal::shared::objects::ObjectOps<Self>> {
                #(
                    if bucket == ::shoal::shared::identity::BucketId::of(#names) {
                        static OPS: ::shoal::shared::objects::MarkerOps<#markers> =
                            ::shoal::shared::objects::MarkerOps::new();
                        return ::std::option::Option::Some(&OPS);
                    }
                )*
                ::std::option::Option::None
            }
        }
    } else {
        quote! {}
    };
    let buckets_ident = format_ident!("{}Buckets", struct_ident);
    // let a benchmark find any table by name and load it from a dataset (F66)
    stream.extend(quote! {
        impl ::shoal::shared::dataset::DatasetSupport for #client_ident {
            /// Every table in this database and whether it opted in, in field order
            fn dataset_tables() -> &'static [(&'static str, bool)] {
                // a const, so the flags read off each table are promoted to a static
                const TABLES: &[(&str, bool)] = &[#(#dataset_flags)*];
                TABLES
            }

            /// Call a visitor back with the row type of the table with this name
            ///
            /// # Arguments
            ///
            /// * `table` - The name of the table
            /// * `visitor` - The visitor to call back
            fn visit_table<V: ::shoal::shared::dataset::DatasetVisitor<Self::QueryKinds>>(
                table: &str,
                visitor: V,
            ) -> Result<V::Output, ::shoal::shared::dataset::DatasetError> {
                match table {
                    #(#dataset_visit_arms)*
                    _ => Err(::shoal::shared::dataset::DatasetError::unknown(
                        table,
                        <Self as ::shoal::shared::dataset::DatasetSupport>::dataset_tables(),
                    )),
                }
            }
        }
    });
    // add our client struct and query support for the client
    stream.extend(quote! {
        pub struct #client_ident {}

        impl ::shoal::shared::traits::QuerySupport for #client_ident {
            /// A hash over every part of this databases schema that can reach the wire
            const SCHEMA_FINGERPRINT: u64 = #schema_fingerprint;

            /// A hash over the structure of this databases schema alone
            const SCHEMA_ID: u64 = #schema_id;

            /// The structural id of this database after each of its fields
            const SCHEMA_LINEAGE: &'static [u64] = #schema_lineage;

            /// The fingerprint of this database after each of its fields
            const FINGERPRINT_LINEAGE: &'static [u64] = #fingerprint_lineage;

            /// The different tables or types of queries we will handle
            type QueryKinds = #query_ident;

            /// The different tables we can get responses from
            type ResponseKinds = #response_ident;

            /// The different tables in this database
            type TableNames = #table_names_ident;

            /// Whether this database declares a bucket
            const HAS_BUCKETS: bool = #has_buckets;

            /// The different buckets in this database
            type BucketNames = #buckets_ident;

            /// Make sure queries have succeeded based on some critiera
            ///
            /// # Arguments
            ///
            /// * `opts` - The options to use when validating query responses
            fn succeeded(
                archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived,
                opts: ::shoal::client::QuerySuceededOpts,
            ) -> Result<(), ::shoal::client::Errors> {
                match archived {
                    #(#succeeded_arms)*
                }
            }

            /// Get the kind of query this is a response to
            ///
            /// # Arguments
            ///
            /// * `archived` - The archived query to get the query kind for
            fn kind(archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived) -> ::shoal::shared::responses::ResponseActionNames {
                match archived {
                    #(#kind_arms)*
                }
            }

            /// Get the exists result from an Exists response
            ///
            /// # Arguments
            ///
            /// * `archived` - The archived response to get the exists result from
            fn get_exists(archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived) -> Option<bool> {
                match archived {
                    #(#get_exists_arms)*
                }
            }

            /// Get the totals this query answered with, if it asked for them
            ///
            /// # Arguments
            ///
            /// * `archived` - The archived response to get the totals from
            fn get_total(
                archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived,
            ) -> Option<&::shoal::shared::totals::ArchivedTotalAnswer> {
                match archived {
                    #(#get_total_arms)*
                }
            }

            /// The query for the totals of the rows a get would answer with
            ///
            /// # Arguments
            ///
            /// * `query` - The get
            /// * `terms` - What is asked of its rows beside how many there are
            fn into_total(
                query: Self::QueryKinds,
                terms: &[::shoal::shared::aggregates::AggregateTerm],
            ) -> Result<Self::QueryKinds, &'static str> {
                match query {
                    #(#into_total_arms)*
                }
            }

            /// Get the failure this query answered with, if it failed
            ///
            /// # Arguments
            ///
            /// * `archived` - The archived response to get the failure from
            fn error(archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived) -> Option<&::shoal::shared::responses::ArchivedResponseError> {
                match archived {
                    #(#error_arms)*
                }
            }

            /// Get why a conditional write was refused, if it was
            ///
            /// # Arguments
            ///
            /// * `archived` - The archived response to get the refusal from
            fn refusal(archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived) -> Option<::shoal::shared::queries::ConditionRefusal> {
                match archived {
                    #(#refusal_arms)*
                }
            }

            /// Bind the aggregates of a parsed SHQL `SELECT` to the fields of its table, with the table's name
            ///
            /// # Arguments
            ///
            /// * `parsed` - The statement
            /// * `query` - Its text, for pointing at what cannot be bound
            fn bind_aggregates(
                parsed: &::shoal::shared::queries::parser::ParsedSelect,
                query: &str,
            ) -> Result<(&'static str, ::shoal::shared::queries::ShqlAggregate), ::shoal::client::ShqlParseError> {
                // Match on the table name, which the statement's keys were bound to already
                match parsed.table_name.as_str() {
                    #(#total_arms)*
                    _ => Err(::shoal::client::ShqlParseError::new(
                        format!("Unknown table '{}'", parsed.table_name),
                        parsed.table_span.0,
                        parsed.table_span.1,
                        query,
                    )),
                }
            }

            /// Bind a parsed SHQL `SELECT` to the get it asks for
            ///
            /// # Arguments
            ///
            /// * `parsed` - The statement
            /// * `query` - Its text, for pointing at what cannot be bound
            fn bind_select(
                parsed: &::shoal::shared::queries::parser::ParsedSelect,
                query: &str,
            ) -> Result<Self::QueryKinds, ::shoal::client::ShqlParseError> {
                // Match on the table name
                match parsed.table_name.as_str() {
                    #(#parse_arms)*
                    #(#generated_parse_arms)*
                    _ => Err(::shoal::client::ShqlParseError::new(
                        format!("Unknown table '{}'", parsed.table_name),
                        parsed.table_span.0,
                        parsed.table_span.1,
                        query,
                    ).with_fix(::shoal::shared::queries::parser::rename_table::<Self>(
                        &parsed.table_name,
                        parsed.table_span,
                    ))),
                }
            }

            /// Bind a parsed SHQL write to the typed query it asks for
            ///
            /// # Arguments
            ///
            /// * `statement` - The write to bind
            fn bind_write(
                statement: &::shoal::shared::queries::parser::ParsedWrite,
            ) -> Result<Self::QueryKinds, ::shoal::shared::queries::parser::WriteError> {
                // Match on the table name
                let table = statement.table();
                match table.name.as_str() {
                    #(#write_arms)*
                    #(#generated_write_arms)*
                    _ => Err(::shoal::shared::queries::parser::WriteError::new(
                        format!("Unknown table '{}'", table.name),
                        table.span,
                    ).with_fix(table.span.and_then(|span| {
                        ::shoal::shared::queries::parser::rename_table::<Self>(&table.name, span)
                    }))),
                }
            }

            /// Parse a SHQL `SCAN` statement into a scan of the table it names
            ///
            /// # Arguments
            ///
            /// * `query` - The SHQL statement to parse
            fn parse_scan(query: &str) -> Result<::shoal::shared::queries::ShqlScan, ::shoal::client::ShqlParseError> {
                // Parse the statement
                let parsed = ::shoal::shared::queries::parser::ParsedScan::new(query)?;
                // an ordered SCAN is read in its declared order, never as a whole table's scan that would leave
                // its UNDER, FROM and TO unread (Resolved #440)
                if parsed.ordered.is_some() {
                    return Err(::shoal::client::ShqlParseError::new(
                        "An ordered SCAN (one naming UNDER) is read as an ordered scan, not a table's scan",
                        0,
                        query.len(),
                        query,
                    ));
                }
                // Match on the table name
                match parsed.table_name.as_str() {
                    #(#scan_arms)*
                    #(#generated_scan_arms)*
                    _ => Err(::shoal::shared::queries::parser::refused_scan_table::<Self>(
                        &parsed.table_name,
                        parsed.table_span,
                        query,
                    )),
                }
            }

            /// Parse a SHQL ordered `SCAN <table> UNDER ..` into an ordered scan of the declared table it names
            ///
            /// # Arguments
            ///
            /// * `query` - The SHQL statement to parse
            fn parse_ordered(query: &str) -> Result<::shoal::shared::queries::ShqlOrdered, ::shoal::client::ShqlParseError> {
                // Parse the statement
                let parsed = ::shoal::shared::queries::parser::ParsedScan::new(query)?;
                if parsed.ordered.is_none() {
                    return Err(::shoal::client::ShqlParseError::new(
                        "An ordered SCAN names its placement with UNDER",
                        0,
                        query.len(),
                        query,
                    ));
                }
                // Match on the table name
                match parsed.table_name.as_str() {
                    #(#ordered_arms)*
                    _ => Err(::shoal::client::ShqlParseError::new(
                        format!("Unknown table '{}' or one that declares no order", parsed.table_name),
                        parsed.table_span.0,
                        parsed.table_span.1,
                        query,
                    ).with_fix(::shoal::shared::queries::parser::rename_table::<Self>(
                        &parsed.table_name,
                        parsed.table_span,
                    ))),
                }
            }

            /// Get the names of every table in this database
            fn table_names() -> &'static [&'static str] {
                &[#(#table_name_strs),*]
            }

            /// Get the stable identity of every table in this database, paired with its name
            fn table_ids() -> Vec<(&'static str, ::shoal::shared::identity::TableId)> {
                vec![#((#table_name_strs, ::shoal::shared::identity::TableId::of(#table_name_strs))),*]
            }

            /// Get each table's own fingerprint, paired with its name
            fn table_fingerprints() -> &'static [(&'static str, u64)] {
                const FINGERPRINTS: &[(&str, u64)] = #table_fingerprints;
                FINGERPRINTS
            }

            /// Get every table a bucket generated, paired with the bucket that generated it
            fn generated_tables() -> &'static [(&'static str, &'static str)] {
                &[#(#generated_pairs),*]
            }

            /// Get the name of every bucket in this database
            fn bucket_names() -> &'static [&'static str] {
                &[#(#bucket_name_strs),*]
            }

            /// Get the stable identity of every bucket in this database, paired with its name
            fn bucket_ids() -> Vec<(&'static str, ::shoal::shared::identity::BucketId)> {
                vec![#((#bucket_name_strs, ::shoal::shared::identity::BucketId::of(#bucket_name_strs))),*]
            }

            #object_queries

            /// Get every projection in this database, paired with the table it projects
            fn projection_names() -> &'static [(&'static str, &'static str)] {
                &[#(#projection_name_pairs),*]
            }

            /// Get the fields for a table and the role each one plays in a query
            ///
            /// # Arguments
            ///
            /// * `table` - The name of the table to get fields for
            fn table_fields(table: &str) -> Option<Vec<::shoal::shared::queries::parser::FieldInfo>> {
                match table {
                    #(#table_fields_arms)*
                    _ => None,
                }
            }

            /// Get every column of a table: its name, every role it was declared with and its type
            ///
            /// # Arguments
            ///
            /// * `table` - The name of the table to get columns for
            fn table_columns(table: &str) -> Option<Vec<::shoal::shared::queries::parser::ColumnInfo>> {
                match table {
                    #(#table_columns_arms)*
                    _ => None,
                }
            }

            /// Get the type validator for a single field in a table
            ///
            /// # Arguments
            ///
            /// * `table` - The name of the table this field is in
            /// * `field` - The name of the field to get a validator for
            fn table_field_validator(
                table: &str,
                field: &str,
            ) -> Option<::shoal::shared::queries::parser::TypeValidator> {
                match table {
                    #(#table_field_validator_arms)*
                    _ => None,
                }
            }

            /// Get the table name from a query
            fn query_table_name(query: &Self::QueryKinds) -> Self::TableNames {
                match query {
                    #(#query_table_name_arms)*
                }
            }

            /// Get the table name from a query still in the buffer it arrived in
            fn archived_query_table(
                archived: &<Self::QueryKinds as ::shoal::rkyv::Archive>::Archived,
            ) -> Self::TableNames {
                match archived {
                    #(#archived_query_table_arms)*
                }
            }

            /// Build the failure a query is answered with when nothing else can answer it
            fn failed(
                table: Self::TableNames,
                id: ::shoal::uuid::Uuid,
                index: usize,
                end: bool,
                error: ::shoal::shared::responses::ResponseError,
            ) -> Self::ResponseKinds {
                match table {
                    #(#failed_arms)*
                }
            }

            /// Get the table name from an archived response
            fn response_table_name(
                archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived,
            ) -> Self::TableNames {
                match archived {
                    #(#response_table_name_arms)*
                }
            }

            /// Format an archived response into column headers and row values
            fn format_response(
                archived: &<Self::ResponseKinds as ::shoal::rkyv::Archive>::Archived,
            ) -> Option<(Vec<&'static str>, Vec<Vec<String>>)> {
                match archived {
                    #(#format_response_arms)*
                }
            }
        }
    });
}
