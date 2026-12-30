//! Completion of a `SCAN` and a `LIST`: where the cursor is in one, and what may be typed there
//!
//! A `SELECT` of aggregates is walked here too, up to its table ([F195](../../../../../../docs/src/features/partition-totals.md)).
//!
//! This is to a scan what the write's walk is to a write. A scan's `WHERE` is a read's, so its operators, values and lists are walked by
//! [`analyze`](super::analyze)'s own arms, and only what follows a whole condition is a scan's to say.

#[cfg(feature = "shql-complete")]
use super::{column_detail, columns_left, keyword_suggestion, Suggestion, SuggestionKind};
use super::{is_keyword, is_literal, CompletionContext, Expecting, Token};
use crate::shared::queries::parser::AggregateFunction;
#[cfg(feature = "shql-complete")]
use crate::shared::groups::MAX_GROUP_FIELDS;
#[cfg(feature = "shql-complete")]
use crate::shared::queries::parser::{is_total, ColumnInfo, ColumnRole};
#[cfg(feature = "shql-complete")]
use crate::shared::traits::QuerySupport;

/// A clause of an ordered `SCAN`, each of which gives fields a value by `=` alone
/// ([F169](../../../../../../docs/src/features/shql-ordered-scan.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderClause {
    /// The `UNDER`, which names the fields that place a partition
    Under,
    /// The `FROM`, which names the fields that order them
    From,
    /// The `TO`, which names those too
    To,
}

/// The kind of thing the grammar of a `SCAN` or a `LIST` expects at the cursor
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectingScan {
    /// The table a `SCAN` reads, or the projection or the first of the aggregates it names before one
    Source,
    /// The table a projection is of ([F197](../../../../../../docs/src/features/shql-scan-projection.md))
    ProjectionTable,
    /// A clause of a scan of a projection that has named its table, or its end, which is never an order's
    ProjectionTableEnd,
    /// Another aggregate
    Aggregate,
    /// The `(` after an aggregate's name
    OpenArgument {
        /// The aggregate
        function: AggregateFunction,
    },
    /// What an aggregate is of
    Argument {
        /// The aggregate, a count of rows until its argument says otherwise
        function: AggregateFunction,
    },
    /// The `)` that closes an aggregate, or the `,` before another field to count
    ArgumentEnd {
        /// The aggregate
        function: AggregateFunction,
    },
    /// Another aggregate, or the `FROM` after them
    AggregateEnd,
    /// The table the aggregates are of
    AggregateTable,
    /// A clause of a scan that has named its table, or its end
    TableEnd {
        /// Whether it asks for aggregates rather than rows
        aggregated: bool,
    },
    /// The name of a filter field, or of an optional one to test for a value
    FilterField,
    /// The field an `OR` joins another value of
    SameField,
    /// Another condition, the clause after the `WHERE`, or the end of the scan
    FilterEnd {
        /// Whether it asks for aggregates rather than rows
        aggregated: bool,
    },
    /// The `NULL` or the `NOT NULL` after an `IS` ([F196](../../../../../../docs/src/features/null-tests.md))
    Null,
    /// The `NULL` after an `IS NOT`
    NotNull,
    /// What follows a null test: all that follows any condition but an `OR`, since it is its field's only one
    NullEnd {
        /// Whether it asks for aggregates rather than rows
        aggregated: bool,
    },
    /// The `BY` of a `GROUP BY`
    By,
    /// The name of a field aggregates are grouped by
    GroupField,
    /// Another field to group by, or the end of the scan
    GroupEnd,
    /// The name of a field a clause of an ordered scan gives a value
    OrderField {
        /// The clause
        clause: OrderClause,
    },
    /// The `=` after that field
    OrderEquals {
        /// The clause
        clause: OrderClause,
        /// The field
        field: String,
    },
    /// The value of that field
    OrderValue {
        /// The clause
        clause: OrderClause,
        /// The field
        field: String,
    },
    /// Another field of the clause, the clause after it, or the end of the scan
    OrderEnd {
        /// The clause
        clause: OrderClause,
    },
    /// The `LIMIT` after a `ROWS`, or the end of the scan
    RowsEnd,
    /// The name of the bucket a `LIST` is of
    Bucket,
    /// The `LIMIT` of a `LIST`, or its end
    BucketEnd,
}

/// How far the tokens of a `SCAN` or a `LIST` have got
#[derive(Debug, Default)]
pub(super) struct ScanWalk {
    /// Whether the tokens are of one at all
    active: bool,
    /// Whether it asks for aggregates rather than rows
    aggregated: bool,
    /// The aggregate the first word of a `SELECT` names, if a paren after it is one's
    first: Option<AggregateFunction>,
    /// Whether the tokens are of a `SELECT` of aggregates, which is a scan's up to its table and a read's from there
    /// ([F195](../../../../../../docs/src/features/partition-totals.md))
    total: bool,
}

impl ScanWalk {
    /// Step past a token of a scan or a listing, or answer `None` for one that is walked as a read's is
    ///
    /// # Arguments
    ///
    /// * `current` - What the grammar expected before this token
    /// * `token` - The token
    /// * `context` - The context being built, whose table and named fields this keeps
    pub(super) fn step(&mut self, current: &Expecting, token: &Token, context: &mut CompletionContext) -> Option<Expecting> {
        // the first keyword says whether this is one of them
        if *current == Expecting::Select {
            let Token::Ident(word) = token else {
                return None;
            };
            let next = if is_keyword(word, "SCAN") {
                ExpectingScan::Source
            } else if is_keyword(word, "LIST") {
                ExpectingScan::Bucket
            } else {
                return None;
            };
            self.active = true;
            return Some(Expecting::Scan(next));
        }
        if !self.active {
            return self.step_total(current, token);
        }
        match current {
            Expecting::Scan(expecting) => Some(self.step_scan(expecting, token, context)),
            // a null test is a scan's alone, though it follows a field as a read's operators do
            Expecting::Operator { .. } if matches!(token, Token::Ident(word) if is_keyword(word, "IS")) => {
                Some(Expecting::Scan(ExpectingScan::Null))
            }
            // a limit is the last clause either has
            Expecting::LimitCount => Some(Expecting::Nothing),
            // and a condition is a read's
            _ => None,
        }
    }

    /// Step past a token of a `SELECT` that only one of aggregates has, or answer `None` for any other
    ///
    /// # Arguments
    ///
    /// * `current` - What the grammar expected before this token
    /// * `token` - The token
    fn step_total(&mut self, current: &Expecting, token: &Token) -> Option<Expecting> {
        match (current, token) {
            // a name is a projection's until a paren after it says it is an aggregate's
            (Expecting::Star, Token::Ident(name)) => {
                self.first = AggregateFunction::from_name(name);
                None
            }
            (Expecting::From, Token::OpenParen) => {
                let function = self.first?;
                self.active = true;
                self.total = true;
                Some(Expecting::Scan(ExpectingScan::Argument { function }))
            }
            // it is of every row it keeps
            (Expecting::Continuation, Token::Ident(word)) if self.total && is_keyword(word, "LIMIT") => Some(Expecting::Nothing),
            _ => None,
        }
    }

    /// Say what is expected after a token that was walked as a read's, which only a whole condition has its own answer for
    ///
    /// # Arguments
    ///
    /// * `next` - What a read would expect
    pub(super) fn settle(&self, next: Expecting) -> Expecting {
        match next {
            Expecting::Continuation if self.active => Expecting::Scan(ExpectingScan::FilterEnd { aggregated: self.aggregated }),
            next => next,
        }
    }

    /// Step past a token where the grammar expected a part only a scan or a listing has
    ///
    /// # Arguments
    ///
    /// * `current` - What the grammar expected before this token
    /// * `token` - The token
    /// * `context` - The context being built, whose table and named fields this keeps
    fn step_scan(&mut self, current: &ExpectingScan, token: &Token, context: &mut CompletionContext) -> Expecting {
        use AggregateFunction as Function;
        use ExpectingScan as Scan;
        // whether this token is a keyword
        let is = |keyword: &str| matches!(token, Token::Ident(word) if is_keyword(word, keyword));
        let next = match (current, token) {
            // a name is the table's until a paren after it says it is an aggregate's
            (Scan::Source, Token::Ident(name)) => {
                context.table = Some(name.clone());
                Scan::TableEnd { aggregated: false }
            }
            (Scan::TableEnd { aggregated: false }, Token::OpenParen) => {
                match context.table.take().and_then(|name| Function::from_name(&name)) {
                    Some(function) => Scan::Argument { function },
                    None => return Expecting::Nothing,
                }
            }
            // or a projection's, once a FROM says it is
            (Scan::TableEnd { aggregated: false }, _) if is("FROM") => {
                context.table = None;
                Scan::ProjectionTable
            }
            (Scan::ProjectionTable, Token::Ident(name)) => {
                context.table = Some(name.clone());
                Scan::ProjectionTableEnd
            }
            (Scan::Aggregate, Token::Ident(name)) => match Function::from_name(name) {
                Some(function) => Scan::OpenArgument { function },
                None => return Expecting::Nothing,
            },
            (Scan::OpenArgument { function }, Token::OpenParen) => Scan::Argument { function: *function },
            // a count is of rows, of fields' values, or of a field's distinct ones
            (Scan::Argument { function: Function::Count }, Token::Star) => Scan::ArgumentEnd { function: Function::Count },
            (Scan::Argument { function: Function::Count }, _) if is("DISTINCT") => Scan::Argument {
                function: Function::CountDistinct,
            },
            (Scan::Argument { function: Function::Count | Function::CountOf }, Token::Ident(_)) => Scan::ArgumentEnd {
                function: Function::CountOf,
            },
            // a DISTINCT with no field after it was the name of one
            (Scan::Argument { function: Function::CountDistinct }, Token::CloseParen) => Scan::AggregateEnd,
            (Scan::Argument { function: Function::CountDistinct }, Token::Comma) => Scan::Argument { function: Function::CountOf },
            (Scan::Argument { function }, Token::Ident(_)) => Scan::ArgumentEnd { function: *function },
            (Scan::ArgumentEnd { function: Function::CountOf }, Token::Comma) => Scan::Argument { function: Function::CountOf },
            (Scan::ArgumentEnd { .. }, Token::CloseParen) => Scan::AggregateEnd,
            (Scan::AggregateEnd, Token::Comma) => Scan::Aggregate,
            (Scan::AggregateEnd, _) if is("FROM") => Scan::AggregateTable,
            (Scan::AggregateTable, Token::Ident(name)) => {
                context.table = Some(name.clone());
                // what follows the table is a read's
                if self.total {
                    self.active = false;
                    return Expecting::Where;
                }
                self.aggregated = true;
                Scan::TableEnd { aggregated: true }
            }
            // the filters of either, and what an aggregate's are grouped by
            (Scan::TableEnd { .. } | Scan::ProjectionTableEnd, _) if is("WHERE") => Scan::FilterField,
            (Scan::TableEnd { aggregated: true } | Scan::FilterEnd { aggregated: true } | Scan::NullEnd { aggregated: true }, _) if is("GROUP") => Scan::By,
            // which names fields of its own, whatever the filter named
            (Scan::By, _) if is("BY") => {
                context.named.clear();
                Scan::GroupField
            }
            (Scan::GroupField, Token::Ident(field)) => {
                context.named.push(field.clone());
                Scan::GroupEnd
            }
            (Scan::GroupEnd, Token::Comma) => Scan::GroupField,
            (Scan::FilterField | Scan::SameField, Token::Ident(field)) => {
                // an OR names the field before it again
                if !context.named.contains(field) {
                    context.named.push(field.clone());
                }
                return Expecting::Operator { field: field.clone() };
            }
            (Scan::Null, _) if is("NOT") => Scan::NotNull,
            (Scan::Null | Scan::NotNull, _) if is("NULL") => Scan::NullEnd { aggregated: self.aggregated },
            (Scan::FilterEnd { .. } | Scan::NullEnd { .. }, _) if is("AND") => Scan::FilterField,
            (Scan::FilterEnd { .. }, _) if is("OR") => Scan::SameField,
            // the clauses of an ordered scan, each in its turn and each with fields of its own
            (Scan::TableEnd { aggregated: false }, _) if is("UNDER") => Self::start(OrderClause::Under, context),
            (Scan::OrderEnd { clause: OrderClause::Under }, _) if is("FROM") => Self::start(OrderClause::From, context),
            (Scan::OrderEnd { clause: OrderClause::Under | OrderClause::From }, _) if is("TO") => Self::start(OrderClause::To, context),
            (Scan::OrderEnd { .. }, _) if is("ROWS") => Scan::RowsEnd,
            (Scan::OrderField { clause }, Token::Ident(field)) => {
                context.named.push(field.clone());
                Scan::OrderEquals { clause: *clause, field: field.clone() }
            }
            (Scan::OrderEquals { clause, field }, Token::Equals) => Scan::OrderValue { clause: *clause, field: field.clone() },
            (Scan::OrderValue { clause, .. }, token) if is_literal(token) => Scan::OrderEnd { clause: *clause },
            (Scan::OrderEnd { clause }, Token::Comma) => Scan::OrderField { clause: *clause },
            // the bucket of a listing
            (Scan::Bucket, Token::Ident(_)) => Scan::BucketEnd,
            // the limit of anything that hands out rows, entries or objects
            (
                Scan::TableEnd { aggregated: false }
                | Scan::ProjectionTableEnd
                | Scan::FilterEnd { aggregated: false }
                | Scan::NullEnd { aggregated: false }
                | Scan::OrderEnd { .. }
                | Scan::RowsEnd
                | Scan::BucketEnd,
                _,
            ) if is("LIMIT") => return Expecting::LimitCount,
            // anything else means this is malformed or finished
            _ => return Expecting::Nothing,
        };
        Expecting::Scan(next)
    }

    /// Start a clause of an ordered scan, which names fields of its own
    ///
    /// # Arguments
    ///
    /// * `clause` - The clause
    /// * `context` - The context being built, whose named fields are forgotten
    fn start(clause: OrderClause, context: &mut CompletionContext) -> ExpectingScan {
        context.named.clear();
        ExpectingScan::OrderField { clause }
    }
}

/// Whether a column is one a clause of an ordered scan gives a value
///
/// # Arguments
///
/// * `clause` - The clause
/// * `column` - The column
#[cfg(feature = "shql-complete")]
fn is_ordered_by(clause: OrderClause, column: &ColumnInfo) -> bool {
    match clause {
        OrderClause::Under => column.has_role(ColumnRole::Place),
        // whichever way it orders them
        OrderClause::From | OrderClause::To => column.roles.iter().any(|role| matches!(role, ColumnRole::Order { .. })),
    }
}

/// Whether a scan can group by a field, or count its distinct values
///
/// The binder is asked, since which types' values are keys is its own to say.
///
/// # Arguments
///
/// * `table` - The table
/// * `field` - The field
#[cfg(feature = "shql-complete")]
fn is_key<S: QuerySupport>(table: &str, field: &str) -> bool {
    S::parse_scan(&format!("SCAN COUNT(DISTINCT {field}) FROM {table}")).is_ok()
}

/// The fields an aggregate may be of
///
/// Its table is named after it, so until one is, the fields of every table are offered, each once with the tables that have it.
///
/// # Arguments
///
/// * `context` - Where the cursor sits in the statement
/// * `takes` - Whether the aggregate takes a column of a table
#[cfg(feature = "shql-complete")]
fn argument_fields<S: QuerySupport>(context: &CompletionContext, takes: impl Fn(&str, &ColumnInfo) -> bool) -> Vec<Suggestion> {
    let tables = S::served().tables;
    // the table that is named after the cursor, if it is one
    if let Some(table) = tables.iter().find(|table| context.table.as_deref() == Some(**table)) {
        let columns = S::table_columns(table).unwrap_or_default();
        return columns
            .iter()
            .filter(|column| takes(table, column))
            .map(|column| Suggestion::new(column.name, SuggestionKind::Field, column_detail(column)))
            .collect();
    }
    // or each field of any of them, with its type in the first that has it
    let mut fields: Vec<(ColumnInfo, Vec<&str>)> = Vec::new();
    for table in tables {
        for column in S::table_columns(table).unwrap_or_default().into_iter().filter(|column| takes(table, column)) {
            match fields.iter_mut().find(|(found, _)| found.name == column.name) {
                Some((_, of)) => of.push(table),
                None => fields.push((column, vec![table])),
            }
        }
    }
    fields
        .into_iter()
        .map(|(column, of)| Suggestion::new(column.name, SuggestionKind::Field, format!("{} of {}", column.type_name, of.join(", "))))
        .collect()
}

/// Each aggregate with the paren it opens, since it is a table's or a projection's name without it
///
/// # Arguments
///
/// * `word` - The word the user is in the middle of typing
/// * `total` - Whether they are a `SELECT`'s, which estimates nothing
#[cfg(feature = "shql-complete")]
pub(super) fn functions(word: &str, total: bool) -> impl Iterator<Item = Suggestion> + '_ {
    AggregateFunction::NAMED
        .iter()
        .filter(move |(_, function)| !(total && *function == AggregateFunction::ApproxCountDistinct))
        .map(move |(name, _)| {
            let suggestion = keyword_suggestion(&format!("{name}("), word);
            Suggestion { detail: "aggregate".to_owned(), ..suggestion }
        })
}

/// The projection a scan names where its table would be, if it is one and no table has its name
///
/// # Arguments
///
/// * `context` - Where the cursor sits in the statement
#[cfg(feature = "shql-complete")]
fn projection_alone<S: QuerySupport>(context: &CompletionContext) -> Option<&'static str> {
    let name = context.table.as_deref().filter(|name| !S::table_names().contains(name))?;
    S::projection_names().iter().map(|(projection, _)| *projection).find(|projection| *projection == name)
}

/// Build every candidate that could follow the cursor in a part only a `SCAN` or a `LIST` has
///
/// # Arguments
///
/// * `expecting` - What its grammar expects
/// * `context` - Where the cursor sits in the statement
/// * `before` - The statement up to the word under the cursor
#[cfg(feature = "shql-complete")]
pub(super) fn scan_candidates<S: QuerySupport>(expecting: &ExpectingScan, context: &CompletionContext, before: &str) -> Vec<Suggestion> {
    use AggregateFunction as Function;
    use ExpectingScan as Scan;
    let columns = context.table.as_ref().and_then(|table| S::table_columns(table)).unwrap_or_default();
    let field = |column: &ColumnInfo| Suggestion::new(column.name, SuggestionKind::Field, column_detail(column));
    let keyword = |keyword: &str| keyword_suggestion(keyword, &context.word);
    let sign = |text: &str, detail: &str| Suggestion::new(text, SuggestionKind::Keyword, detail);
    // the fields of a clause it has yet to name
    let left = |wanted: &dyn Fn(&ColumnInfo) -> bool| columns_left(&columns, &context.named, wanted);
    let filtered = |column: &ColumnInfo| column.has_role(ColumnRole::Filter);
    // a field that is no filter may still be tested for a value, if it can be without one (F196)
    let tested = |column: &ColumnInfo| column.optional && !filtered(column);
    let conditioned = || !left(&|column| filtered(column) || tested(column)).is_empty();
    // and those left to group by, none once a page would have no room to name another
    let grouping = || {
        let of = context.table.as_deref().unwrap_or_default();
        if context.named.len() < MAX_GROUP_FIELDS { left(&|column| is_key::<S>(of, column.name)) } else { Vec::new() }
    };
    // a SELECT's aggregates are fewer, and its table binds them as a scan's would
    let total = is_total(before);
    let functions = || functions(&context.word, total);
    let table = |name: &str| Suggestion::new(name, SuggestionKind::Table, "table");
    match expecting {
        // a table is what most scans read, so those come first, then what its rows may be cut to
        Scan::Source => {
            let tables = S::served().tables.into_iter().map(table);
            tables.chain(super::projections::<S>()).chain(functions()).collect()
        }
        // only a table that has the projection
        Scan::ProjectionTable => {
            let fits = |name: &&str| S::parse_scan(&format!("{before}{name}")).is_ok();
            S::served().tables.into_iter().filter(fits).map(table).collect()
        }
        // an order is read whole or in its entries, so its clauses are not offered
        Scan::ProjectionTableEnd => vec![keyword("WHERE"), keyword("LIMIT")],
        Scan::Aggregate => functions().collect(),
        Scan::OpenArgument { .. } => vec![sign("(", "start of its field")],
        Scan::Argument { function: Function::Count } if total => vec![sign("*", "every row")],
        Scan::Argument { function: Function::Count } => {
            let mut arguments = vec![sign("*", "every row"), keyword("DISTINCT")];
            arguments.extend(argument_fields::<S>(context, |_, _| true));
            arguments
        }
        Scan::Argument { function: Function::CountOf } => argument_fields::<S>(context, |_, _| true),
        Scan::Argument { function: Function::CountDistinct | Function::ApproxCountDistinct } => {
            argument_fields::<S>(context, |table, column| is_key::<S>(table, column.name))
        }
        Scan::Argument { .. } => argument_fields::<S>(context, |_, column| column.has_role(ColumnRole::Aggregate)),
        Scan::ArgumentEnd { function: Function::CountOf } => vec![sign(")", "end of the aggregate"), sign(",", "another field")],
        Scan::ArgumentEnd { .. } => vec![sign(")", "end of the aggregate")],
        Scan::AggregateEnd => vec![keyword("FROM"), sign(",", "another aggregate")],
        // the tables the binder takes these aggregates of, or all of them where it is the aggregates that are wrong
        Scan::AggregateTable => {
            let tables = S::served().tables;
            // a SELECT's keys are not written yet, so its aggregates are asked of a scan
            let asked = match total {
                true => format!("SCAN{}", &before.trim_start()["SELECT".len()..]),
                false => before.to_owned(),
            };
            let fits = |name: &&str| S::parse_scan(&format!("{asked}{name}")).is_ok();
            let fitting: Vec<&str> = tables.iter().copied().filter(fits).collect();
            let offered = if fitting.is_empty() { tables } else { fitting };
            offered.into_iter().map(table).collect()
        }
        // a projection has yet to say whose it is
        Scan::TableEnd { aggregated: false } if projection_alone::<S>(context).is_some() => vec![keyword("FROM")],
        Scan::TableEnd { aggregated: true } => vec![keyword("WHERE"), keyword("GROUP")],
        Scan::TableEnd { aggregated: false } => {
            let mut clauses = vec![keyword("WHERE")];
            // only a table that declares an order has one to read
            if columns.iter().any(|column| is_ordered_by(OrderClause::Under, column)) {
                clauses.push(keyword("UNDER"));
            }
            clauses.push(keyword("LIMIT"));
            clauses
        }
        // only what the binder would take, each named once
        Scan::FilterField => left(&filtered).into_iter().chain(left(&tested)).map(field).collect(),
        Scan::SameField => {
            columns.iter().filter(|column| context.named.last().is_some_and(|named| named == column.name)).map(field).collect()
        }
        Scan::FilterEnd { aggregated } => {
            let mut next = Vec::new();
            if conditioned() {
                next.push(keyword("AND"));
            }
            next.push(keyword("OR"));
            // an aggregate hands out its whole total, and rows are no groups
            next.push(keyword(if *aggregated { "GROUP" } else { "LIMIT" }));
            next
        }
        Scan::Null => vec![keyword("NULL"), keyword("NOT")],
        Scan::NotNull => vec![keyword("NULL")],
        Scan::NullEnd { aggregated } => {
            let mut next = Vec::new();
            if conditioned() {
                next.push(keyword("AND"));
            }
            next.push(keyword(if *aggregated { "GROUP" } else { "LIMIT" }));
            next
        }
        Scan::By => vec![keyword("BY")],
        Scan::GroupField => grouping().into_iter().map(field).collect(),
        // nothing else follows a group, so nothing is offered once every field it can name is named
        Scan::GroupEnd if grouping().is_empty() => Vec::new(),
        Scan::GroupEnd => vec![sign(",", "another field")],
        Scan::OrderField { clause } => left(&|column| is_ordered_by(*clause, column)).into_iter().map(field).collect(),
        Scan::OrderEquals { .. } => vec![sign("=", "equals")],
        Scan::OrderValue { field, .. } => super::field_values::<S>(context, field),
        // a clause is refused until each of its fields has a value
        Scan::OrderEnd { clause } if !left(&|column| is_ordered_by(*clause, column)).is_empty() => vec![sign(",", "another field")],
        Scan::OrderEnd { clause } => {
            let after: &[&str] = match clause {
                OrderClause::Under => &["FROM", "TO", "ROWS", "LIMIT"],
                OrderClause::From => &["TO", "ROWS", "LIMIT"],
                OrderClause::To => &["ROWS", "LIMIT"],
            };
            after.iter().map(|clause| keyword(clause)).collect()
        }
        Scan::RowsEnd | Scan::BucketEnd => vec![keyword("LIMIT")],
        Scan::Bucket => S::bucket_names().iter().map(|name| Suggestion::new(*name, SuggestionKind::Bucket, "bucket")).collect(),
    }
}

/// Whether a `SCAN` or a `LIST` may end where the cursor is
///
/// # Arguments
///
/// * `expecting` - What its grammar expects
/// * `context` - Where the cursor sits in the statement
#[cfg(feature = "shql-complete")]
pub(super) fn may_end<S: QuerySupport>(expecting: &ExpectingScan, context: &CompletionContext) -> bool {
    match expecting {
        // a projection alone names no table
        ExpectingScan::TableEnd { aggregated: false } => projection_alone::<S>(context).is_none(),
        ExpectingScan::TableEnd { aggregated: true }
        | ExpectingScan::ProjectionTableEnd
        | ExpectingScan::FilterEnd { .. }
        | ExpectingScan::NullEnd { .. }
        | ExpectingScan::GroupEnd
        | ExpectingScan::RowsEnd
        | ExpectingScan::BucketEnd => true,
        // a clause of an order is whole once each of its fields has a value
        ExpectingScan::OrderEnd { clause } => {
            let columns = context.table.as_ref().and_then(|table| S::table_columns(table)).unwrap_or_default();
            columns_left(&columns, &context.named, &|column| is_ordered_by(*clause, column)).is_empty()
        }
        _ => false,
    }
}
