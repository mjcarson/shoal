//! Generate the traits and code required for a database in Shoal

use quote::{format_ident, quote};

use crate::schema::{Declared, Schema};

/// Extend a token stream with a `ShoalDatabase` implementation for a database struct
///
/// Every arm is built over the schema's tables rather than its fields, and reaches a table through
/// its access path: a field for a table the author declared, and a field of a bucket for each of
/// the two tables the bucket generated ([F79](../../../../docs/src/features/bucket-schema.md)).
///
/// # Arguments
///
/// * `stream` - The stream to extend
/// * `schema` - The tables in this database and the fields holding them
pub fn add(stream: &mut proc_macro2::TokenStream, schema: &Schema) {
    // the database struct's name
    let struct_ident = &schema.db;
    // build our new idents
    let client_ident = format_ident!("{}Client", struct_ident);
    let table_names_ident = format_ident!("{}TableNames", struct_ident);
    let query_ident = format_ident!("{struct_ident}QueryKinds");
    let response_ident = format_ident!("{struct_ident}ResponseKinds");
    // the borrowed mirror, which a reply built out of resident rows is serialized through
    let response_ref_ident = format_ident!("{struct_ident}ResponseKindsRef");
    // build our new table arms, one per field: a table's own, or a bucket assembled from its two
    let new_arms = schema.fields.iter().map(|declared| {
        // the table one of this schema's tables is built as
        let build = |table: usize| {
            let table = &schema.tables[table];
            let table_type = &table.table_type;
            let variant = &table.row;
            quote! {
                <#table_type>::new(shard_name, #table_names_ident::#variant, #table_names_ident::#variant, shard_archive_map, loader_channels, conf, medium_priority, merge_priority, memory_usage, lru, shard_local_tx).await?
            }
        };
        match declared {
            Declared::Table { ident, table, .. } => {
                let table = build(*table);
                quote! {
                    #ident: #table,
                }
            }
            Declared::Bucket {
                ident,
                ty,
                objects,
                stripes,
                ..
            } => {
                let objects = build(*objects);
                let stripes = build(*stripes);
                quote! {
                    #ident: <#ty>::assemble(#objects, #stripes),
                }
            }
        }
    });
    // build our spawn loader kind arms
    let spawn_loader_arms = schema.tables.iter().map(|table| {
        // how this table is reached
        let field_ident = &table.access;
        // build our spawn loader arm for this field
        quote! {
            // get the storage engine this table needs
            let needed = self.#field_ident.loader_kind();
            // a table with no storage engine has nothing to read back, so it has no loader
            //
            // this is checked before the spawned set rather than after, since a table that
            // claimed a kind it does not need would mark that kind spawned without spawning
            // it and starve a table declared after it that does need one
            let wanted = needed != ::shoal::storage::Loaders::None;
            // only spawn this loader if it is needed and has not yet been spawned
            if wanted && !spawned.contains(&needed) {
                // get the correct load rx channel
                let (_, loader_rx) = loader_channels
                    .entry(needed.clone())
                    .or_insert_with(|| ::shoal::kanal::unbounded_async());
                // spawn this loader
                self.#field_ident
                    .spawn_loader(table_map, loader_rx, shard_local_tx)
                    .await?;
                // add our newly spawned loader to our spawned loader set
                spawned.push(needed);
            }
        }
    });
    // build our recovery stat arms
    let recovery_stats_arms = schema.tables.iter().map(|table| {
        // how this table is reached
        let field_ident = &table.access;
        // fold what this tables recovery discarded into our total
        quote! {
            // add this tables counts to the ones we already have
            stats.merge(self.#field_ident.recovery_stats());
        }
    });
    // build our index size arms
    let index_bytes_arms = schema.tables.iter().map(|table| {
        // how this table is reached
        let field_ident = &table.access;
        quote! {
            // add this tables partition index to the total
            bytes += self.#field_ident.index_bytes();
        }
    });
    // build our handle query arms
    let handle_arms = schema
        .tables
        .iter()
        .map(|table| {
            // how this table is reached, and the row it holds
            let field_ident = &table.access;
            let variant_ident = &table.row;
            // the projections it declared
            let declared = &table.projections;
            // build the name of this tables projection enum
            let projection_ident = format_ident!("{}Projection", variant_ident);
            // build one arm per projection, each picking up the row type it answers with
            //
            // the table is generic in what it builds, so this match is the only place a
            // projection costs anything at runtime, and it runs once per query rather than
            // once per row
            let projection_arms = declared.iter().map(|projection| {
                quote! {
                    #projection_ident::#projection => {
                        // how to serialize a reply whose rows are still in the partitions
                        // holding them, into the variant this projection answers in
                        //
                        // the table calls this while the scan's borrow is alive, which is why
                        // it is handed down rather than the borrowed reply being handed up:
                        // an answer carrying a lifetime cannot leave the table that found it
                        // while `self` is still borrowed for the reply after it
                        fn seal(
                            response: ::shoal::shared::responses::Response<
                                ::shoal::shared::row_ref::RowRef<'_, #projection>,
                            >,
                        ) -> Result<::shoal::rkyv::util::AlignedVec<16>, ::shoal::rkyv::rancor::Error> {
                            ::shoal::rkyv::to_bytes(&#response_ref_ident::#projection(response))
                        }
                        match self.#field_ident.handle::<#projection>(meta, query, seal).await {
                            Some((client, query_id, stamps, answer)) => {
                                // an answer that is still a value is wrapped here; one that is
                                // already bytes was wrapped by `seal` before it became them
                                let wrapped = match answer {
                                    ::shoal::server::messages::Answer::Open(response) => {
                                        ::shoal::server::messages::Answer::Open(
                                            #response_ident::#projection(response),
                                        )
                                    }
                                    ::shoal::server::messages::Answer::Sealed(bytes) => {
                                        ::shoal::server::messages::Answer::Sealed(bytes)
                                    }
                                };
                                Some((client, query_id, stamps, wrapped))
                            }
                            None => None,
                        }
                    }
                }
            });
            // build our handle query arm for this field
            quote! {
                #query_ident::#variant_ident(query) => {
                    // a get can ask to be answered with a subset of each rows fields, which
                    // decides the row type this table builds and the variant it answers in
                    match query.projection() {
                        #(#projection_arms)*
                        // a get that named no projection, and every query that is not a get,
                        // answers with whole rows
                        _ => {
                            // the identity projection's sealer, which is the one that matters:
                            // a get that named no projection is the one whose rows can be
                            // answered with where they lie rather than copied first
                            fn seal(
                                response: ::shoal::shared::responses::Response<
                                    ::shoal::shared::row_ref::RowRef<'_, #variant_ident>,
                                >,
                            ) -> Result<::shoal::rkyv::util::AlignedVec<16>, ::shoal::rkyv::rancor::Error> {
                                ::shoal::rkyv::to_bytes(&#response_ref_ident::#variant_ident(response))
                            }
                            match self.#field_ident.handle::<#variant_ident>(meta, query, seal).await {
                                Some((client, query_id, stamps, answer)) => {
                                    // wrap our response with the right table kind, unless the
                                    // table already sealed it into those bytes itself
                                    let wrapped = match answer {
                                        ::shoal::server::messages::Answer::Open(response) => {
                                            ::shoal::server::messages::Answer::Open(
                                                #response_ident::#variant_ident(response),
                                            )
                                        }
                                        ::shoal::server::messages::Answer::Sealed(bytes) => {
                                            ::shoal::server::messages::Answer::Sealed(bytes)
                                        }
                                    };
                                    Some((client, query_id, stamps, wrapped))
                                }
                                None => None,
                            }
                        }
                    }
                },
            }
        });
    // build our mark evictable partitions arms
    let mark_evictable_arms = schema.tables.iter().map(|table| {
        // how this table is reached, and the row it holds
        let field_ident = &table.access;
        let variant_ident = &table.row;
        // build our evict partition arm for this table
        quote! {
            #table_names_ident::#variant_ident=> self.#field_ident.mark_evictable(generation, partitions),
        }
    });
    // build our evict partitions arms
    let evict_arms = schema.tables.iter().map(|table| {
        // how this table is reached, and the row it holds
        let field_ident = &table.access;
        let variant_ident = &table.row;
        // build our evict partition arm for this table
        quote! {
            #table_names_ident::#variant_ident=> self.#field_ident.evict(victims),
        }
    });
    // build our flush arms
    let flush_arms = schema.tables.iter().map(|table| {
        // how this table is reached
        let field_ident = &table.access;
        // build our flush arm for this field
        quote! {
            self.#field_ident.flush().await?;
        }
    });
    // build our compaction due arms
    let compaction_due_arms = schema.tables.iter().map(|table| {
        // how this table is reached
        let field_ident = &table.access;
        // build our compaction due arm for this field
        quote! {
            // one table being due is enough, so stop looking at the first one
            if self.#field_ident.compaction_due() {
                return true;
            }
        }
    });
    // build our handle flushed arms
    let handle_flushed_arms = schema.tables.iter().map(|table| {
        // how this table is reached, and the row it holds
        let field_ident = &table.access;
        let variant_ident = &table.row;
        // build our handle flushed arm for this field
        quote! {
            // get all flushed queries in their specific format
            let specific = self.#field_ident.get_flushed().await?;
            // wrap and add our specific queries
            let wrapped = specific
                .drain(..)
                .map(|(client, query_id, attempt, span, stamps, resp)| (client, query_id, attempt, span, stamps, #response_ident::#variant_ident(resp)));
            // extend our response list with our wrapped queries
            flushed.extend(wrapped);
        }
    });
    // build our load partition arms
    let load_partition_arms = schema.tables.iter().map(|table| {
        // how this table is reached, and the row it holds
        let field_ident = &table.access;
        let variant_ident = &table.row;
        // build our load partition arm for this field
        quote! {
            #table_names_ident::#variant_ident=> {
                //  get this partition loads table name and partition id
                let table = loaded_kinds.table;
                let id = loaded_kinds.loaded.partition_id;
                // a load is where an archive is validated, so it can fail on a corrupt one
                match self.#field_ident.load_partition(loaded_kinds.loaded).await? {
                    // nothing was parked on this partition, so there is nobody to release
                    ::shoal::tables::PartitionLoad::Idle => (),
                    ::shoal::tables::PartitionLoad::Loaded(unblocked, generation) => {
                        // build a mark evictable message for this partition so we don't mark this as
                        // evictable until we have completed all blocked queries to prevent load/reloading
                        // the same partition over and over again
                        //
                        // the generation we get back is the newest one that has been compacted, not the
                        // one we are writing in, since the queries we are about to release can write to
                        // this partition and their intents would not be in an archive yet
                        //
                        // its fence is the lowest level of the queries it follows, so it is taken after every one of
                        // them even where a lower level's query waits behind higher work (Resolved #546)
                        let behind = ::shoal::server::messages::released_behind(&unblocked);
                        let mark_evict_msg = ::shoal::server::messages::ServerMsg::MarkEvictable { generation, table, partitions: vec![id], behind };
                        // convert our unblocked queries into shard messages
                        for (meta, unwrapped) in unblocked {
                            // wrap our query
                            let query = #query_ident::#variant_ident(unwrapped);
                            // build our shard message
                            let query_msg = ::shoal::server::messages::ServerMsg::Released { meta, query };
                            // send this message
                            shard_local_tx.send(query_msg).await?;
                        }
                        // send our partition is evictable message after this query is finished
                        shard_local_tx.send(mark_evict_msg).await?;
                    }
                    // this load gave up part way through, so replay what it released carrying
                    // the failure it released them with
                    //
                    // no mark evictable message follows this one, unlike a load that succeeded:
                    // nothing entered this tables partitions and nothing was taken out of the
                    // lru that has to be put back
                    ::shoal::tables::PartitionLoad::Failed(released) => {
                        for (meta, unwrapped) in released {
                            // wrap our query
                            let query = #query_ident::#variant_ident(unwrapped);
                            // build our shard message
                            let query_msg = ::shoal::server::messages::ServerMsg::Released { meta, query };
                            // send this message
                            shard_local_tx.send(query_msg).await?;
                        }
                    }
                }
            }
        }
    });
    // build our fail partition arms
    let fail_partition_arms = schema.tables.iter().map(|table| {
        // how this table is reached, and the row it holds
        let field_ident = &table.access;
        let variant_ident = &table.row;
        // build our fail partition arm for this field
        quote! {
            #table_names_ident::#variant_ident => {
                // take the queries that were parked on this partition, if there were any
                if let Some(released) = self.#field_ident.fail_partition(partition_id, span, error.as_ref()) {
                    // replay each of them, marked to answer without the read that failed
                    //
                    // no mark evictable message follows this one, unlike a load that
                    // succeeded: nothing was read, so nothing entered this tables partitions
                    // and nothing was taken out of the lru that has to be put back
                    for (meta, unwrapped) in released {
                        // wrap our query
                        let query = #query_ident::#variant_ident(unwrapped);
                        // build our shard message
                        let query_msg = ::shoal::server::messages::ServerMsg::Released { meta, query };
                        // send this message
                        shard_local_tx.send(query_msg).await?;
                    }
                }
            }
        }
    });
    // build our write command arms: the table, the partition key and the serialized intent
    let write_command_arms = schema.tables.iter().map(|table| {
        // how this table is reached, and the row it holds
        let field_ident = &table.access;
        let variant_ident = &table.row;
        let row_ident = &table.row;
        quote! {
            #query_ident::#row_ident(query) => Ok(self
                .#field_ident
                .build_intent(query, form)?
                .map(|(key, payload)| (#table_names_ident::#variant_ident, key, payload))),
        }
    });
    // build our conditional arms: the wire version each table's query's condition needs
    let condition_wire_arms = schema.tables.iter().map(|table| {
        let row_ident = &table.row;
        quote! {
            #query_ident::#row_ident(query) => query.condition_wire(),
        }
    });
    // build our apply command arms
    let apply_command_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.apply(command, generation, skip_disk),
        }
    });
    // build our write response arms, in each table's own variant
    let write_response_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        let row_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => {
                let data = match result.kind {
                    ::shoal::server::replication::ResultKind::Insert => ::shoal::shared::responses::ResponseAction::Insert(result.ok),
                    ::shoal::server::replication::ResultKind::Delete => ::shoal::shared::responses::ResponseAction::Delete(result.ok),
                    ::shoal::server::replication::ResultKind::Update => ::shoal::shared::responses::ResponseAction::Update(result.ok),
                    // a scrub or a placement command is proposed by the shard and never answered to a client
                    ::shoal::server::replication::ResultKind::Scrub
                    | ::shoal::server::replication::ResultKind::Placement => ::shoal::shared::responses::ResponseAction::Insert(result.ok),
                    // a conditional write that was not applied answers why
                    ::shoal::server::replication::ResultKind::Refused(reason) => ::shoal::shared::responses::ResponseAction::Refused(reason),
                };
                #response_ident::#row_ident(::shoal::shared::responses::Response::<#row_ident> { id, index, data, end })
            }
        }
    });
    // build our stripe commit arms: each bucket's stripe table reads the row a command inserts
    let stripe_commit_arms = schema.buckets.iter().map(|bucket| {
        let stripes = &bucket.stripes;
        quote! {
            #table_names_ident::#stripes => ::shoal::tables::intent_row::<#stripes>(&command.payload)
                .map(::shoal::shared::stripes::StripeRow::from),
        }
    });
    // build our request load arms
    let request_load_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.request_load(partition_key, span).await,
        }
    });
    // build our compaction sink arms
    let compaction_sink_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            if let Some(sink) = self.#field_ident.compaction_sink() {
                sinks.push((#table_names_ident::#variant_ident, sink));
            }
        }
    });
    // build our digest arms
    let digest_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.digest().await,
        }
    });
    // build our order check arms: an unsorted table compares its index, a sorted one keeps none (F164)
    let order_check_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        match table.kind {
            crate::tables::TableKinds::Unsorted => quote! {
                #table_names_ident::#variant_ident => self.#field_ident.check_order().await,
            },
            crate::tables::TableKinds::Sorted => quote! {
                #table_names_ident::#variant_ident => Ok(::shoal::server::replication::OrderCheck::default()),
            },
        }
    });
    // build our order index arms, a sorted table keeping none (F165)
    let order_index_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        match table.kind {
            crate::tables::TableKinds::Unsorted => quote! {
                #table_names_ident::#variant_ident => self.#field_ident.order_index(),
            },
            crate::tables::TableKinds::Sorted => quote! {
                #table_names_ident::#variant_ident => None,
            },
        }
    });
    // build our canonical cut arms
    let canonical_cut_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.canonical_cut(tablets).await,
        }
    });
    // build our snapshot partition arms
    let snapshot_partition_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.snapshot_partitions(tablets),
        }
    });
    // build our walk arms, one page of one tablet of each table
    let walk_tablet_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.walk(bounds),
        }
    });
    // build our scan arms: a spec of each table read once as its own types, and its rows written by
    // its projection; a bucket's generated tables are reached only through its listing (O176)
    let read_scan_spec_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => Err("a generated table is never scanned"),
            };
        }
        quote! {
            #table_names_ident::#variant_ident => {
                ::shoal::server::tables::walk::spec::read::<#variant_ident>(spec)
                    .map(|(spec, nulls)| ::shoal::server::tables::walk::spec::ReadSpec::new(spec, nulls))
            }
        }
    });
    let scan_rows_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => Box::pin(async move {
                    Err(::shoal::server::ServerError::GlommioGeneric(
                        "a generated table is never scanned".into(),
                    ))
                }),
            };
        }
        let projection_ident = format_ident!("{}Projection", variant_ident);
        // one arm a projection, each naming the row type its chunks are written as
        let projection_arms = table.projections.iter().map(|projection| {
            quote! {
                #projection_ident::#projection => {
                    ::shoal::server::tables::walk::rows::encode::<#variant_ident, #projection>(
                        spec, partitions, open, body, budget, steps, given_up,
                    )
                    .await
                }
            }
        });
        quote! {
            #table_names_ident::#variant_ident => Box::pin(async move {
                // the spec its page's admission read for this table, never read again here (O176)
                let spec = spec.of::<#variant_ident>()?;
                match spec.spec.projection {
                    #(#projection_arms)*
                    // a scan that named no projection is answered with whole rows
                    _ => {
                        ::shoal::server::tables::walk::rows::encode::<#variant_ident, #variant_ident>(
                            spec, partitions, open, body, budget, steps, given_up,
                        )
                        .await
                    }
                }
            }),
        }
    });
    // build our aggregate arms: the kind of each field an aggregate may name, and its rows folded into
    // an aggregate; a bucket's generated tables aggregate nothing (F156)
    let aggregate_kind_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => None,
            };
        }
        quote! {
            #table_names_ident::#variant_ident => {
                <#variant_ident as ::shoal::shared::traits::ShoalTableSupport>::aggregate_kind(position)
            }
        }
    });
    // and what a scan may be grouped by of each table, and the least a row of it takes archived (F191)
    let group_table_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => ::shoal::shared::groups::GroupTable::default(),
            };
        }
        quote! {
            #table_names_ident::#variant_ident => ::shoal::shared::groups::GroupTable::of::<#variant_ident>(),
        }
    });
    let scan_aggregate_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => Box::pin(async move {
                    Err(::shoal::server::ServerError::GlommioGeneric(
                        "a generated table is never scanned".into(),
                    ))
                }),
            };
        }
        quote! {
            #table_names_ident::#variant_ident => Box::pin(async move {
                // the spec its page's admission read for this table, never read again here (O176)
                let spec = spec.of::<#variant_ident>()?;
                ::shoal::server::tables::walk::aggregate::fold::<#variant_ident>(spec, partitions, body, steps).await
            }),
        }
    });
    // build our tablet holds arms, whether each table holds anything of a tablet
    let tablet_holds_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.tablet_holds(tablet),
        }
    });
    // build our tablet counts arms, what a table holds of a tablet from its counts (O174)
    let tablet_counts_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.tablet_counts(tablet),
        }
    });
    // build our partition size arms, and those that say a partition's key from memory and from a record; a
    // bucket's generated tables are shown to nobody, so their keys are never said (F193)
    let resident_sizes_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.resident_sizes(tablet),
        }
    });
    let resident_key_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => Ok(::shoal::server::tables::sizes::ResidentKey::Deleted),
            };
        }
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.resident_key(id),
        }
    });
    let record_key_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => Ok(None),
            };
        }
        // read as the kind of partition its table writes
        let read = match table.kind {
            crate::tables::TableKinds::Sorted => format_ident!("sorted_record_key"),
            crate::tables::TableKinds::Unsorted => format_ident!("unsorted_record_key"),
        };
        quote! {
            #table_names_ident::#variant_ident => ::shoal::server::tables::sizes::#read::<#variant_ident>(bytes),
        }
    });
    // build our encode tablet arms, an encode step of a table's planned partitions (F137)
    let encode_tablet_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        // a bucket's generated tables are never scanned in rows, so no step holds their rows to a spec
        if table.bucket.is_some() {
            return quote! {
                #table_names_ident::#variant_ident => self.#field_ident.encode_batch(batch, out),
            };
        }
        // one arm a projection, each naming the type a kept row is built as on the loop (O188)
        let projection_ident = format_ident!("{}Projection", variant_ident);
        let projection_arms = table.projections.iter().map(|projection| {
            quote! {
                #projection_ident::#projection => self.#field_ident.encode_batch_as::<#projection>(batch, out),
            }
        });
        quote! {
            #table_names_ident::#variant_ident => match batch.spec {
                // a page whose spec filters or projects has its rows held to it on the loop (O188)
                Some(spec) => match spec.of::<#variant_ident>()?.spec.projection {
                    #(#projection_arms)*
                    // a page that projects nothing takes its kept rows whole
                    _ => self.#field_ident.encode_batch_as::<#variant_ident>(batch, out),
                },
                None => self.#field_ident.encode_batch(batch, out),
            },
        }
    });
    // build our walked stripe arms, one for each bucket's stripe table
    let walked_stripe_arms = schema.buckets.iter().map(|bucket| {
        let marker = &bucket.marker;
        let stripes = &bucket.stripes;
        quote! {
            #table_names_ident::#stripes => Some(::shoal::server::tables::walk::walked_stripe::<#marker>(bytes)),
        }
    });
    // build our listing arms, one for each bucket's object table, which a listing alone reads (F158)
    let scan_listing_arms = schema.buckets.iter().map(|bucket| {
        let marker = &bucket.marker;
        let objects = &bucket.objects;
        quote! {
            #table_names_ident::#objects => Box::pin(async move {
                ::shoal::server::tables::walk::listing::encode::<#marker>(partitions, open, body, budget, steps, given_up)
                    .await
            }),
        }
    });
    // build our walked object arms, one for each bucket's object table (M20)
    let walked_object_arms = schema.buckets.iter().map(|bucket| {
        let marker = &bucket.marker;
        let objects = &bucket.objects;
        quote! {
            #table_names_ident::#objects => Some(::shoal::server::tables::walk::walked_object::<#marker>(bytes)),
        }
    });
    // build our evict tablets arms
    let evict_tablets_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.evict_tablets(tablets),
        }
    });
    // build our install partitions arms
    let install_partitions_arms = schema.tables.iter().map(|table| {
        let field_ident = &table.access;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => self.#field_ident.install_partitions(tablets, records),
        }
    });
    // build our fold intents arms, one per table, each naming its own type so the engine is
    // reached through the table's partition and row types
    let fold_intents_arms = schema.tables.iter().map(|table| {
        let field_type = &table.table_type;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => <#field_type>::fold_intents(shard_name, #table_names_ident::#variant_ident, conf).await,
        }
    });
    // build our export arms, one per table, each naming its own type the same way
    let export_archives_arms = schema.tables.iter().map(|table| {
        let field_type = &table.table_type;
        let variant_ident = &table.row;
        quote! {
            #table_names_ident::#variant_ident => <#field_type>::export_archives(shard_names, conf, path, provenance, group, schema_id).await,
        }
    });
    // build our table-of-id arms
    let table_of_id_arms = schema.tables.iter().map(|table| {
        let variant_ident = &table.row;
        quote! {
            if id == ::shoal::shared::traits::TableNameSupport::table_id(&#table_names_ident::#variant_ident) {
                return Some(#table_names_ident::#variant_ident);
            }
        }
    });
    // the names of the persistent tables, read off the field types
    let persistent_names: Vec<String> = schema
        .tables
        .iter()
        .filter(|table| table.persistent)
        .map(|table| table.row.to_string())
        .collect();
    // build our shutdown arms
    let shutdown_arms = schema.tables.iter().map(|table| {
        // how this table is reached; a bucket's two are moved out of it one at a time
        let field_ident = &table.access;
        // build our shutdown arm for this field
        quote! {
            self.#field_ident.shutdown().await?;
        }
    });
    // build our ShoalDatabase impl
    stream.extend(quote! {
        #[automatically_derived]
        impl ::shoal::ShoalDatabase for #struct_ident {
            /// This databases external client type
            type ClientType = #client_ident;

            /// The different tables in this database
            type TableNames = #table_names_ident;

            /// Create a new shoal db instance
            ///
            /// # Arguments
            ///
            /// * `shard_name` - The id of the shard that owns this table
            /// * `conf` - A shoal config
            async fn new(
                shard_name: &str,
                shard_archive_map: &::shoal::storage::FullArchiveMap<Self::TableNames>,
                loader_channels: &mut std::collections::HashMap<
                    ::shoal::storage::Loaders,
                    (::shoal::kanal::AsyncSender<::shoal::storage::LoaderMsg<Self::TableNames>>, ::shoal::kanal::AsyncReceiver<::shoal::storage::LoaderMsg<Self::TableNames>>),
                >,
                conf: &::shoal::server::Conf,
                medium_priority: ::shoal::glommio::TaskQueueHandle,
                merge_priority: ::shoal::glommio::TaskQueueHandle,
                memory_usage: &std::sync::Arc<std::cell::RefCell<usize>>,
                lru: &std::sync::Arc<std::cell::RefCell<::shoal::server::memory::EvictionList<(Self::TableNames, u64)>>>,
                shard_local_tx: &::shoal::kanal::AsyncSender<::shoal::server::messages::ServerMsg<Self>>,
            ) -> Result<Self, ::shoal::server::ServerError> {
                let db = #struct_ident {
                    #(#new_arms)*
                };
                Ok(db)
            }

            /// Initialize the different loaders for our storage kinds
            async fn init_storage_loaders(
                &self,
                table_map: &::shoal::storage::FullArchiveMap<Self::TableNames>,
                loader_channels: &mut std::collections::HashMap<
                    ::shoal::storage::Loaders,
                    (::shoal::kanal::AsyncSender<::shoal::storage::LoaderMsg<Self::TableNames>>, ::shoal::kanal::AsyncReceiver<::shoal::storage::LoaderMsg<Self::TableNames>>),
                >,
                shard_local_tx: &::shoal::kanal::AsyncSender<::shoal::server::messages::ServerMsg<Self>>,
            ) -> Result<(), ::shoal::server::ServerError> {
                // create a list to keep track of our spawned loaders
                let mut spawned = Vec::with_capacity(1);
                // spawn this loader if needed
                #(#spawn_loader_arms)*
                Ok(())
            }

            /// Get what replaying every tables intent logs had to discard
            fn recovery_stats(&self) -> ::shoal::storage::RecoveryStats {
                // start with nothing discarded
                let mut stats = ::shoal::storage::RecoveryStats::default();
                // add in what each of our tables recovery discarded
                #(#recovery_stats_arms)*
                stats
            }

            /// The bytes every table's partition index holds, estimated from their capacities
            fn index_bytes(&self) -> usize {
                // start with nothing counted
                let mut bytes = 0usize;
                // add in each tables index
                #(#index_bytes_arms)*
                bytes
            }

            /// Turn one query of an already validated bundle back into one we can execute
            ///
            /// # Arguments
            ///
            /// * `archived` - The query to deserialize, read out of the bundle it arrived in
            fn deserialize_query(
                archived: &<<Self::ClientType as ::shoal::shared::traits::QuerySupport>::QueryKinds as ::shoal::rkyv::Archive>::Archived,
            ) -> Result<
                <Self::ClientType as ::shoal::shared::traits::QuerySupport>::QueryKinds,
                ::shoal::rkyv::rancor::Error,
            > {
                // copy this querys own bytes out of the bundle they arrived in
                ::shoal::rkyv::deserialize::<_, ::shoal::rkyv::rancor::Error>(archived)
            }

            /// Handle messages for different table types
            async fn handle(
                &mut self,
                meta: ::shoal::server::messages::QueryMetadata,
                typed_query: <Self::ClientType as ::shoal::shared::traits::QuerySupport>::QueryKinds,
            ) -> Option<(
                ::shoal::uuid::Uuid,
                ::shoal::uuid::Uuid,
                ::shoal::server::stage_profile::StageStamps,
                ::shoal::server::messages::Answer<
                    <Self::ClientType as ::shoal::shared::traits::QuerySupport>::ResponseKinds,
                >,
            )> {
                // match on the right query and execute it
                match typed_query {
                    #(#handle_arms)*
                }
            }

            /// Mark partitions as evictable if they are no longer in the intent log
            ///
            /// # Arguments
            ///
            /// * `table_name` - The name of the table with the partition to mark as evictable
            /// * `generation` - The generation of data to mark as evictable
            /// * `partitions` - The partitions to mark as evictable
            fn mark_evictable(
                &mut self,
                table_name: Self::TableNames,
                generation: u64,
                partitions: Vec<u64>,
            ) {
                match table_name {
                    #(#mark_evictable_arms)*
                }
            }


            /// Evict specific partitions from a table
            ///
            /// # Arguments
            ///
            /// * `table_name` - The name of the table to evict data from
            /// * `victims` - The partitions to evict
            fn evict(&mut self, table_name: Self::TableNames, victims: Vec<u64>) {
                match table_name {
                    #(#evict_arms)*
                }
            }

            /// Flush any in flight writes to disk
            async fn flush(&mut self) -> Result<(), ::shoal::server::ServerError> {
                #(#flush_arms)*
                Ok(())
            }

            /// Check if any of our tables intent logs are due to be rotated
            fn compaction_due(&self) -> bool {
                #(#compaction_due_arms)*
                // no table has grown past the size it rotates at
                false
            }

            /// Get all flushed messages and send their response back
            ///
            /// # Arguments
            ///
            /// * `flushed` - The flushed response to send back
            async fn handle_flushed(
                &mut self,
                flushed: &mut Vec<(
                    ::shoal::uuid::Uuid,
                    ::shoal::uuid::Uuid,
                    u64,
                    ::shoal::tracing::Span,
                    ::shoal::server::stage_profile::StageStamps,
                    <Self::ClientType as ::shoal::shared::traits::QuerySupport>::ResponseKinds,
                )>,
            ) -> Result<(), ::shoal::server::ServerError> {
                #(#handle_flushed_arms)*
                Ok(())
            }

            /// Load a partition and execute any pending queries
            async fn load_partition(
                &mut self,
                loaded_kinds: ::shoal::server::messages::LoadedPartitionKinds<Self>,
                shard_local_tx: &::shoal::kanal::AsyncSender<::shoal::server::messages::ServerMsg<Self>>,
            ) -> Result<(), ::shoal::server::ServerError> {
                match loaded_kinds.table {
                    #(#load_partition_arms)*
                };
                Ok(())
            }

            /// Release the queries waiting on a partition that could not be read
            async fn fail_partition(
                &mut self,
                table: Self::TableNames,
                partition_id: u64,
                span: &::shoal::tracing::Span,
                error: Option<::shoal::shared::responses::ResponseError>,
                shard_local_tx: &::shoal::kanal::AsyncSender<::shoal::server::messages::ServerMsg<Self>>,
            ) -> Result<(), ::shoal::server::ServerError> {
                match table {
                    #(#fail_partition_arms)*
                };
                Ok(())
            }

            /// The command a write proposes through its tablet group, or none for a read, in the form its
            /// cluster's activated wire reads: an update carrying the bound every copy holds it to (item 378),
            /// and a key its name (item 453)
            fn write_command(
                &self,
                query: &<Self::ClientType as ::shoal::shared::traits::QuerySupport>::QueryKinds,
                form: ::shoal::tables::IntentForm,
            ) -> Result<Option<(Self::TableNames, u64, Vec<u8>)>, ::shoal::server::ServerError> {
                match query {
                    #(#write_command_arms)*
                }
            }

            /// The wire version a query's condition needs, or none if it is not a conditional write
            fn condition_wire(
                query: &<Self::ClientType as ::shoal::shared::traits::QuerySupport>::QueryKinds,
            ) -> Option<u8> {
                match query {
                    #(#condition_wire_arms)*
                }
            }

            /// Apply a committed command to the table it names
            fn apply_command(
                &mut self,
                table: Self::TableNames,
                command: &::shoal::shared::protocol::peer::Command,
                generation: u64,
                skip_disk: bool,
            ) -> ::shoal::tables::ApplyStep {
                match table {
                    #(#apply_command_arms)*
                }
            }

            /// The stripe row a command of a bucket's stripe table inserts, if it is a stripe commit
            #[allow(unreachable_patterns)]
            fn stripe_commit_of(
                table: Self::TableNames,
                command: &::shoal::shared::protocol::peer::Command,
            ) -> ::std::option::Option<::shoal::shared::stripes::StripeRow> {
                match table {
                    #(#stripe_commit_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            /// The response a proposal's result is answered with
            fn write_response(
                table: Self::TableNames,
                id: ::shoal::uuid::Uuid,
                index: usize,
                end: bool,
                result: ::shoal::server::replication::CommandResult,
            ) -> <Self::ClientType as ::shoal::shared::traits::QuerySupport>::ResponseKinds {
                match table {
                    #(#write_response_arms)*
                }
            }

            /// Ask a table for a partition a replicated apply needs
            async fn request_load(
                &mut self,
                table: Self::TableNames,
                partition_key: u64,
                span: &::shoal::tracing::Span,
            ) -> Result<bool, ::shoal::server::ServerError> {
                match table {
                    #(#request_load_arms)*
                }
            }

            /// Every table's compactor channel
            fn compaction_sinks(&self) -> Vec<(Self::TableNames, ::shoal::kanal::AsyncSender<::shoal::storage::CompactionJob>)> {
                let mut sinks = Vec::new();
                #(#compaction_sink_arms)*
                sinks
            }

            /// Hash a table's applied state, archived partitions included
            async fn digest_table(&self, table: Self::TableNames) -> Result<(u64, u64), ::shoal::server::ServerError> {
                match table {
                    #(#digest_arms)*
                }
            }

            /// Compare a table's order index on this shard with its live partitions
            async fn check_order(&self, table: Self::TableNames) -> Result<::shoal::server::replication::OrderCheck, ::shoal::server::ServerError> {
                match table {
                    #(#order_check_arms)*
                }
            }

            /// A table's order index on this shard, none for a table that declares no order
            fn order_index(&self, table: Self::TableNames) -> Option<::std::rc::Rc<::shoal::storage::fs::order_index::OrderIndex>> {
                match table {
                    #(#order_index_arms)*
                }
            }

            /// Take a canonical cut of some tablets of a table, for a scrub
            async fn canonical_cut(&self, table: Self::TableNames, tablets: &[u16]) -> Result<::shoal::server::replication::PendingDigest, ::shoal::server::ServerError> {
                match table {
                    #(#canonical_cut_arms)*
                }
            }

            /// Every resident partition of some tablets of a table, for a volatile snapshot
            fn snapshot_partitions(&self, table: Self::TableNames, tablets: &[u16]) -> Vec<(u64, Vec<u8>)> {
                match table {
                    #(#snapshot_partition_arms)*
                }
            }

            /// Capture one page of a walk of a tablet of a table
            fn walk_tablet(&self, table: Self::TableNames, bounds: &::shoal::server::tables::walk::WalkBounds) -> Result<::shoal::server::tables::walk::PendingWalk, ::shoal::server::ServerError> {
                match table {
                    #(#walk_tablet_arms)*
                }
            }

            /// Read a scan's spec of a table once, as the table's own types (F143, O176)
            fn read_scan_spec(
                table: Self::TableNames,
                spec: &[u8],
            ) -> Result<::shoal::server::tables::walk::spec::ReadSpec, &'static str> {
                match table {
                    #(#read_scan_spec_arms)*
                }
            }

            /// Write some of a scan page's partitions of a table into its answer in rows (F143)
            #[allow(clippy::too_many_arguments)]
            fn scan_rows<'a>(
                table: Self::TableNames,
                spec: &'a ::shoal::server::tables::walk::spec::ReadSpec,
                partitions: &'a [::shoal::server::tables::walk::WalkedPartition],
                open: bool,
                body: &'a mut ::shoal::server::tables::walk::rows::RowsBody,
                budget: &'a ::std::sync::Arc<::shoal::server::budget::Budget>,
                steps: &'a mut ::shoal::server::steps::Steps,
                given_up: &'a dyn Fn() -> bool,
            ) -> ::shoal::server::tables::walk::rows::Encoding<'a> {
                match table {
                    #(#scan_rows_arms)*
                }
            }

            /// Write some of a listing's partitions of a bucket's object table into its answer (F158)
            #[allow(clippy::too_many_arguments, unreachable_patterns, unused_variables)]
            fn scan_listing<'a>(
                table: Self::TableNames,
                partitions: &'a [::shoal::server::tables::walk::WalkedPartition],
                open: bool,
                body: &'a mut ::shoal::server::tables::walk::rows::RowsBody,
                budget: &'a ::std::sync::Arc<::shoal::server::budget::Budget>,
                steps: &'a mut ::shoal::server::steps::Steps,
                given_up: &'a dyn Fn() -> bool,
            ) -> ::shoal::server::tables::walk::rows::Encoding<'a> {
                match table {
                    #(#scan_listing_arms)*
                    // a listing reads a bucket's object table and nothing else
                    _ => Box::pin(async move {
                        Err(::shoal::server::ServerError::GlommioGeneric(
                            "a listing reads a bucket's object table alone".into(),
                        ))
                    }),
                }
            }

            /// What kind of number a field of a table's rows is, if a scan's aggregate may name it (F156)
            fn aggregate_kind(
                table: Self::TableNames,
                position: u16,
            ) -> Option<::shoal::shared::aggregates::AggregateKind> {
                match table {
                    #(#aggregate_kind_arms)*
                }
            }

            /// What a scan may be grouped by of a table, and the least a row of it takes archived (F191)
            fn group_table(table: Self::TableNames) -> ::shoal::shared::groups::GroupTable {
                match table {
                    #(#group_table_arms)*
                }
            }

            /// Fold some of a scan page's partitions of a table into its aggregate (F156)
            fn scan_aggregate<'a>(
                table: Self::TableNames,
                spec: &'a ::shoal::server::tables::walk::spec::ReadSpec,
                partitions: &'a [::shoal::server::tables::walk::WalkedPartition],
                body: &'a mut ::shoal::server::tables::walk::aggregate::AggregateBody,
                steps: &'a mut ::shoal::server::steps::Steps,
            ) -> ::shoal::server::tables::walk::aggregate::AggregateFold<'a> {
                match table {
                    #(#scan_aggregate_arms)*
                }
            }

            /// Whether a table holds any partition of a tablet, from its counts (F141)
            fn tablet_holds(&self, table: Self::TableNames, tablet: u16) -> bool {
                match table {
                    #(#tablet_holds_arms)*
                }
            }

            /// What a table holds of a tablet, resident and archived, from its counts (O174)
            fn tablet_counts(&self, table: Self::TableNames, tablet: u16) -> ::shoal::server::tables::walk::TabletCounts {
                match table {
                    #(#tablet_counts_arms)*
                }
            }

            /// What a table holds in memory of each partition of a tablet (F193)
            fn resident_sizes(&self, table: Self::TableNames, tablet: u16) -> ::std::collections::HashMap<u64, ::shoal::server::tables::sizes::ResidentSize> {
                match table {
                    #(#resident_sizes_arms)*
                }
            }

            /// The key of a partition as a table's memory has it (F193)
            fn resident_key(&self, table: Self::TableNames, id: u64) -> Result<::shoal::server::tables::sizes::ResidentKey, ::shoal::server::ServerError> {
                match table {
                    #(#resident_key_arms)*
                }
            }

            /// The key of the partition an archived record of a table is of (F193)
            fn record_key(table: Self::TableNames, bytes: &[u8]) -> Result<Option<Vec<String>>, ::shoal::server::ServerError> {
                match table {
                    #(#record_key_arms)*
                }
            }

            /// An encode step of some of a table's planned partitions (F137)
            fn encode_tablet(
                &self,
                table: Self::TableNames,
                batch: &::shoal::server::tables::walk::EncodeBatch,
                out: &mut Vec<Option<::shoal::server::tables::walk::Captured>>,
            ) -> Result<::shoal::server::tables::walk::EncodeTook, ::shoal::server::ServerError> {
                match table {
                    #(#encode_tablet_arms)*
                }
            }

            /// A walked partition of a bucket's stripe table as a stripe row
            #[allow(unreachable_patterns)]
            fn walked_stripe(table: Self::TableNames, bytes: &[u8]) -> Option<Result<::shoal::shared::stripes::StripeRow, ::shoal::server::ServerError>> {
                match table {
                    #(#walked_stripe_arms)*
                    _ => None,
                }
            }

            /// A walked partition of a bucket's object table as its row
            #[allow(unreachable_patterns)]
            fn walked_object(table: Self::TableNames, bytes: &[u8]) -> Option<Result<::shoal::shared::objects::ObjectRow, ::shoal::server::ServerError>> {
                match table {
                    #(#walked_object_arms)*
                    _ => None,
                }
            }

            /// Drop every resident partition of some tablets of a table
            fn evict_tablets(&mut self, table: Self::TableNames, tablets: &[u16]) {
                match table {
                    #(#evict_tablets_arms)*
                }
            }

            /// Replace every resident partition of some tablets of a table with a snapshot's records
            fn install_partitions(&mut self, table: Self::TableNames, tablets: &[u16], records: Vec<(u64, Vec<u8>)>) -> Result<(), ::shoal::server::ServerError> {
                match table {
                    #(#install_partitions_arms)*
                }
            }

            /// The table a stable identity names
            fn table_of_id(id: ::shoal::shared::identity::TableId) -> Option<Self::TableNames> {
                #(#table_of_id_arms)*
                None
            }

            /// The names of every persistent table
            fn persistent_tables() -> Vec<&'static str> {
                vec![#(#persistent_names),*]
            }

            /// Fold a shard's intent logs of a table into its archives, with no table built
            async fn fold_intents(shard_name: &str, table: Self::TableNames, conf: &::shoal::server::Conf) -> Result<u64, ::shoal::server::ServerError> {
                match table {
                    #(#fold_intents_arms)*
                }
            }

            /// Write every archived partition some shards hold of a table as one snapshot file
            async fn export_archives(
                shard_names: &[String],
                table: Self::TableNames,
                conf: &::shoal::server::Conf,
                path: &::std::path::Path,
                provenance: &::shoal::server::replication::snapshot::SnapshotProvenance,
                group: ::shoal::shared::identity::GroupId,
                schema_id: u64,
            ) -> Result<::shoal::server::replication::snapshot::SnapshotManifest, ::shoal::server::ServerError> {
                match table {
                    #(#export_archives_arms)*
                }
            }

            /// Shutdown this table and flush any data to disk if needed
            async fn shutdown(mut self) -> Result<(), ::shoal::server::ServerError> {
                #(#shutdown_arms)*
                Ok(())
            }
        }
    });
}
