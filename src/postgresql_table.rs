// SPDX-FileCopyrightText: Copyright (c) 2026 Codcel
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// This file is part of Codcel (https://codcel.io).
// See LICENSE-MIT and LICENSE-APACHE in the project root.

use crate::postgresql_table_loader::{
    ensure_t_table_from_parquet, ensure_table_from_parquet, has_row_numbers, PostgreSqlColumnType,
    PostgresSqlColumn, ROW_NUMBER,
};
use async_trait::async_trait;
use codcel_calculation_engine::input::Input;
use codcel_calculation_engine::lookup_reference_base::filter_no_match_error;
use codcel_calculation_engine::value::Value;
use codcel_calculation_engine::value_format::ValueFormat;
use codcel_table_engine::codcel_table::CodcelTable;
use codcel_table_engine::column_type::ColumnType;
use codcel_table_engine::condition::Condition;
use codcel_table_engine::row_match::{approximate_match_in_row, match_in_row};
use codcel_table_engine::sql_modifiers::{SqlAggregate, SqlModifiers};
use codcel_table_engine::table_constants::{
    like_pattern, BLANK_LOOKUP_VALUE, X_MATCH_MODE_EXACT, X_MATCH_MODE_EXACT_NEXT_LARGEST,
    X_MATCH_MODE_EXACT_NEXT_SMALLEST, X_MATCH_MODE_WILDCARD, X_SEARCH_MODE_REVERSE,
};
use codcel_table_engine::table_functions::{mixed_cell, typed_cell, TableFunctions};
use codcel_table_engine::value_totals::{
    can_total_by, totals_by_value_query, ConditionColumn, TOTAL_CELLS,
};
use futures::stream::{self, StreamExt};
use log::debug;
use sqlx::postgres::{PgArguments, PgPoolOptions, PgRow};
use sqlx::{Arguments, AssertSqlSafe, Executor, Row};
use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// Quote a PostgreSQL identifier (column/table name) to prevent SQL injection.
fn qident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Escapes a string value for use in SQL queries (prevents SQL injection in string literals)
fn escape_sql_string(value: &str) -> String {
    value.replace('\'', "''")
}

/// The 1-based position of a row in the table, in the queries of [`PostgreSQLTable::search_query`].
const ROW_POSITION: &str = "codcel_row_position";

/// The comparison of an XLOOKUP or XMATCH: the column's expression and the SQL literal for
/// `lookup_value`. `None` when the column can hold no such value: text in a column of numbers, say.
/// The value comes from the caller, so nothing but a checked number or a quoted text is returned.
fn search_operands(
    lookup_value: &str,
    quoted_column: &str,
    column_type: &PostgreSqlColumnType,
    value_format: &ValueFormat,
) -> Option<(String, String)> {
    match column_type {
        PostgreSqlColumnType::Text => Some((
            format!("UPPER({quoted_column})"),
            format!("UPPER('{}')", escape_sql_string(lookup_value)),
        )),
        PostgreSqlColumnType::Boolean => {
            let value = lookup_value.to_lowercase().parse::<bool>().ok()?;
            Some((quoted_column.to_string(), value.to_string()))
        }
        PostgreSqlColumnType::Bytea => None,
        _ => {
            let number = lookup_value
                .replace(&value_format.decimal_separator, ".")
                .parse::<f64>()
                .ok()
                .filter(|number| number.is_finite())?;
            Some((
                format!("CAST({quoted_column} AS FLOAT)"),
                format!("CAST('{number}' AS FLOAT)"),
            ))
        }
    }
}

/// The SQL condition for the row an XLOOKUP or XMATCH finds: equal to the lookup value, or the
/// nearest below or above it, or like its pattern. `None` when no row can match.
fn search_condition(
    lookup_value: &str,
    quoted_column: &str,
    column_type: &PostgreSqlColumnType,
    quoted_table: &str,
    match_mode: i32,
    value_format: &ValueFormat,
) -> Option<String> {
    let is_text = matches!(column_type, PostgreSqlColumnType::Text);
    if lookup_value == BLANK_LOOKUP_VALUE {
        // A text cell without a value is stored as an empty text.
        return Some(if is_text {
            format!("COALESCE({quoted_column}, '') = ''")
        } else {
            format!("{quoted_column} IS NULL")
        });
    }
    // Only text has wildcards: a number is looked up as it is.
    let wildcard = match_mode == X_MATCH_MODE_WILDCARD && is_text;
    let pattern = like_pattern(lookup_value);
    let (column, value) = search_operands(
        if wildcard { &pattern } else { lookup_value },
        quoted_column,
        column_type,
        value_format,
    )?;
    // PostgreSQL has no MIN or MAX of booleans.
    let nearest = |operator: &str, order: &str| {
        format!("{column} = (SELECT {column} FROM {quoted_table} WHERE {column} {operator} {value} ORDER BY {column} {order} LIMIT 1)")
    };
    match match_mode {
        _ if wildcard => Some(format!("{column} LIKE {value}")),
        X_MATCH_MODE_EXACT | X_MATCH_MODE_WILDCARD => Some(format!("{column} = {value}")),
        X_MATCH_MODE_EXACT_NEXT_SMALLEST => Some(nearest("<=", "DESC")),
        X_MATCH_MODE_EXACT_NEXT_LARGEST => Some(nearest(">=", "ASC")),
        _ => None,
    }
}

/// Quote multiple column identifiers, splitting by comma
fn quote_columns(columns: &str) -> String {
    columns
        .split(',')
        .map(|s| qident(s.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The SELECT expression for an aggregate over `columns`, of the rows a FILTER returns (`filtered`) or
/// of the table itself. It is always a `DOUBLE PRECISION`: PostgreSQL's own type depends on the aggregate and the column (`COUNT` a bigint, `AVG` of integers a numeric).
fn aggregate_select(
    aggregate: &SqlAggregate,
    columns: &[String],
    column_types: &HashMap<String, ColumnType>,
    filtered: bool,
) -> String {
    let double = |expression: &str| format!("CAST({expression} AS DOUBLE PRECISION)");
    let expression = match aggregate {
        SqlAggregate::Count => "COUNT(*)".to_string(),
        // FILTER returns a blank cell as a value, which COUNTA counts.
        SqlAggregate::CountA if filtered => format!("COUNT(*) * {}", columns.len().max(1)),
        SqlAggregate::CountA => columns
            .iter()
            .map(|column| match column_types.get(column) {
                // A text cell without a value is stored as an empty text.
                Some(column_type) if column_type.is_text() => {
                    format!("COUNT(NULLIF({}, ''))", qident(column))
                }
                _ => format!("COUNT({})", qident(column)),
            })
            .collect::<Vec<_>>()
            .join(" + "),
        SqlAggregate::CountNumbers => {
            let counts: Vec<String> = columns
                .iter()
                .filter_map(|column| match column_types.get(column) {
                    // A column of numbers and text is stored as text.
                    Some(ColumnType::Text) => Some(format!(
                        "COUNT(CASE WHEN {} ~ '{NUMBER_PATTERN}' THEN 1 END)",
                        qident(column)
                    )),
                    Some(column_type) if column_type.is_numeric() => {
                        Some(format!("COUNT({})", qident(column)))
                    }
                    _ => None,
                })
                .collect();
            if counts.is_empty() {
                "0".to_string()
            } else {
                counts.join(" + ")
            }
        }
        _ => {
            // Numbers only: Excel ignores text and booleans in a range.
            let numeric: Vec<String> = columns
                .iter()
                .filter_map(|column| match column_types.get(column) {
                    // A column of numbers and text, or with blank cells, is stored as text.
                    Some(ColumnType::Text) => {
                        let name = qident(column);
                        Some(format!(
                            "CASE WHEN {name} ~ '{NUMBER_PATTERN}' THEN {} END",
                            double(&name)
                        ))
                    }
                    Some(column_type) if column_type.is_numeric() => Some(double(&qident(column))),
                    _ => None,
                })
                .collect();
            if numeric.is_empty() {
                // No column of numbers: there is nothing to aggregate, and text cannot be.
                format!(
                    "{}(CAST(NULL AS DOUBLE PRECISION))",
                    aggregate.sql_function()
                )
            } else {
                aggregate.build_aggregate_select(&numeric)
            }
        }
    };
    double(&expression)
}

impl PostgresSqlColumn {
    /// The value of a cell of this column of text.
    fn text(&self, text: String) -> Value {
        if self.is_mixed {
            mixed_cell(&text)
        } else {
            Value::String(text)
        }
    }
}

/// A text that is a number.
const NUMBER_PATTERN: &str = r"^\s*[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?\s*$";

/// Build SQL clause fragments from SqlModifiers.
/// Returns (order_clause, limit_clause). SORT and UNIQUE are not in the query: see
/// [`SqlModifiers::arranged`].
/// - `order_clause`: " ORDER BY ..." or ""
/// - `limit_clause`: " LIMIT ... OFFSET ..." or ""
fn build_modifier_clauses(modifiers: &SqlModifiers, col_list: &[String]) -> (String, String) {
    let order = modifiers
        .order_by
        .as_ref()
        .filter(|_| modifiers.sorts_in_query());
    let order_clause = if let Some(order) = order {
        let parts: Vec<String> = order
            .iter()
            .map(|(idx, desc)| {
                let col = if *idx > 0 && *idx <= col_list.len() {
                    qident(&col_list[*idx - 1])
                } else {
                    qident(&col_list[0])
                };
                // Blank cells are last either way.
                format!("{} {} NULLS LAST", col, if *desc { "DESC" } else { "ASC" })
            })
            .collect();
        format!(" ORDER BY {}", parts.join(", "))
    } else {
        String::new()
    };

    let limit = modifiers
        .limit_offset
        .filter(|_| modifiers.limits_in_query());
    let limit_clause = if let Some((limit, offset)) = limit {
        format!(" LIMIT {} OFFSET {}", limit, offset)
    } else {
        String::new()
    };

    (order_clause, limit_clause)
}

/// Convert PostgreSqlColumnType to the abstract ColumnType used by condition.rs
fn pg_type_to_column_type(pg_type: &PostgreSqlColumnType) -> ColumnType {
    match pg_type {
        PostgreSqlColumnType::Text => ColumnType::Text,
        PostgreSqlColumnType::Integer => ColumnType::Integer,
        PostgreSqlColumnType::BigInt => ColumnType::BigInt,
        PostgreSqlColumnType::Real => ColumnType::Float,
        PostgreSqlColumnType::DoublePrecision => ColumnType::Double,
        PostgreSqlColumnType::Boolean => ColumnType::Boolean,
        PostgreSqlColumnType::Date => ColumnType::Date,
        PostgreSqlColumnType::Timestamp => ColumnType::Timestamp,
        PostgreSqlColumnType::Bytea => ColumnType::Binary,
    }
}

/// Pre-built SQL query templates for common table operations.
///
/// These templates are constructed once during table initialization and reused
/// throughout the table's lifetime. This optimization avoids repeated string
/// allocations and maximizes PostgreSQL's prepared statement cache hits.
///
/// All fields are private as this is an internal optimization detail.
/// Users interact with these templates indirectly through [`PostgreSQLTable`] methods.
#[derive(Debug, Clone)]
pub struct PreparedQueryTemplates {
    /// SELECT {all_cols} FROM {table} - for fetching all columns.
    #[allow(dead_code)]
    select_all: Arc<str>,
    /// SELECT {all_cols} FROM {table} LIMIT 1 OFFSET $1 - for row-by-index access.
    #[allow(dead_code)]
    select_row_by_offset: Arc<str>,
    /// SELECT COUNT(*) FROM {table} - for row counting.
    count_rows: Arc<str>,
    /// INSERT INTO {table} ({cols}) VALUES ({placeholders}) - for adding rows.
    insert_row: Arc<str>,
    /// UPDATE {table} SET {col=$n, ...} WHERE {id_col} = ${n+1} - for updating rows.
    update_row: Arc<str>,
    /// DELETE FROM {table} WHERE {id_col} = $1 - for deleting rows.
    delete_row: Arc<str>,
    /// SELECT {all_cols} FROM {table} WHERE {id_col} = $1 - for reading a single row by ID.
    read_row: Arc<str>,
}

/// A PostgreSQL-backed table that implements Excel-like lookup and filter operations.
///
/// `PostgreSQLTable` provides a high-level interface for working with PostgreSQL tables
/// that support Excel-compatible functions like VLOOKUP, HLOOKUP, XLOOKUP, INDEX, MATCH,
/// and FILTER. It also supports CRUD operations (add, read, update, delete rows).
///
/// # Creating a Table
///
/// Use the [`PostgreSQLTable::init`] method to create a new instance. This will:
/// - Create the database if it doesn't exist
/// - Create the table from a Parquet file schema if it doesn't exist
/// - Optionally insert data from the Parquet file
///
/// # Trait Implementation
///
/// This struct implements the `CodcelTable` trait from `codcel_table_engine`, providing
/// all the standard table operations used by the Codcel calculation engine.
///
/// # Thread Safety
///
/// The underlying `sqlx::PgPool` is thread-safe and can be shared across async tasks.
/// However, `PostgreSQLTable` itself does not implement `Clone` or `Sync`.
#[derive(Debug)]
pub struct PostgreSQLTable {
    table_name: String,
    //postgresql_url: String,
    postgresql_columns: Vec<PostgresSqlColumn>,
    db: sqlx::PgPool,
    /// Cached column name -> index mapping for O(1) lookups.
    column_cache: HashMap<String, usize>,
    /// Pre-computed quoted table name for SQL queries (avoids repeated allocations).
    quoted_table_name: String,
    /// Pre-computed quoted column names for SQL queries (avoids repeated allocations).
    quoted_column_names: Vec<String>,
    /// Pre-built SQL query templates for frequently-used operations.
    query_templates: PreparedQueryTemplates,
    /// The quoted name of the column that numbers the rows. A table made before 0.2.2 has none: its
    /// rows come as PostgreSQL returns them.
    row_number: Option<String>,
}

impl PostgreSQLTable {
    // Helper to apply dynamic table functions for values marked with the "*F*<fn_name>" pattern.
    // If the marker is present and the function exists and succeeds, returns the function result; otherwise returns the original value.
    async fn apply_table_functions_to_value(
        value: Value,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Value {
        if let Ok(text) = value.string(value_format) {
            if let Some(typed) = typed_cell(&text) {
                return typed;
            }
            if let Some(func_name) = text.strip_prefix("*P*") {
                // Parameterized table function: *P*template_name:const1:const2:...
                if let Some(ref param_map) = table_functions.param_functions {
                    let mut parts = func_name.splitn(2, ':');
                    let template_name = parts.next().unwrap_or("");
                    let constants_str = parts.next().unwrap_or("");
                    let params: Vec<Value> = constants_str
                        .split(':')
                        .filter(|s| !s.is_empty())
                        .map(|s| {
                            // Try i32 first to preserve integer types (e.g., "1" → I32(1))
                            if let Ok(i) = s.parse::<i32>() {
                                Value::I32(i)
                            } else if let Ok(f) = s.parse::<f64>() {
                                Value::F64(f)
                            } else {
                                Value::String(s.to_string())
                            }
                        })
                        .collect();
                    if let Some(fun) = param_map.get(template_name) {
                        if let Ok(res) = fun(Arc::new(input.clone()), params).await {
                            return res;
                        }
                    }
                }
            } else if let Some(func_name) = text.strip_prefix("*F*") {
                if let Some(ref map) = table_functions.functions {
                    if let Some(fun) = map.get(func_name) {
                        if let Ok(res) = fun(Arc::new(input.clone())).await {
                            return res;
                        }
                    }
                }
            }
        }
        value
    }

    /// Initializes a new PostgreSQL table from Parquet file(s).
    ///
    /// This async constructor creates the database and table if they don't exist,
    /// and optionally loads data from the Parquet file. It handles two modes:
    ///
    /// - **Standard mode**: When `filename == crud_filename` or `column_names` is empty,
    ///   creates a table with columns matching the Parquet schema directly.
    /// - **T-table mode**: When `filename != crud_filename` and `column_names` is provided,
    ///   creates a table with a synthetic `c0` UUID column and custom column names.
    ///
    /// # Arguments
    ///
    /// * `filename` - Path to the main Parquet data file
    /// * `file_shortname` - Short name derived from the filename (used for table naming)
    /// * `db_name` - Name of the PostgreSQL database to use (created if it doesn't exist)
    /// * `column_names` - Custom column names for t-table mode (empty for standard mode)
    /// * `crud_filename` - Path to the CRUD operations Parquet file
    /// * `crud_file_shortname` - Short name for CRUD file (used for table naming in t-table mode)
    /// * `insert_rows` - If true, insert data from Parquet into the table
    /// * `unique_columns` - Column names that should have UNIQUE constraints
    /// * `optional_columns` - Column names that should allow NULL values
    ///
    /// # Returns
    ///
    /// A fully initialized [`PostgreSQLTable`] instance.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * Database creation or connection fails
    /// * Parquet file cannot be read
    /// * Table creation fails
    /// * Data insertion fails
    ///
    /// # Environment Variables
    ///
    /// * `CODCEL_POSTGRESQL_URL` - PostgreSQL connection URL (defaults to `postgresql://{username}@localhost:5432/`)
    #[allow(clippy::too_many_arguments)]
    pub async fn init(
        filename: String,
        file_shortname: &str,
        db_name: &str,
        column_names: Vec<String>,
        crud_filename: String,
        crud_file_shortname: &str,
        insert_rows: bool,
        unique_columns: Vec<String>,
        optional_columns: Vec<String>,
    ) -> Result<PostgreSQLTable, Box<dyn Error + Send + Sync>> {
        let table_name = if filename != crud_filename && !column_names.is_empty() {
            crud_file_shortname
                .replace(".parquet", "")
                .replace("_xyz0", "")
        } else {
            file_shortname.replace(".parquet", "").replace("_xyz0", "")
        };

        let postgresql_url = std::env::var("CODCEL_POSTGRESQL_URL").unwrap_or_else(|_| {
            let user = whoami::username().unwrap_or("codcel".to_string());
            format!("postgresql://{user}@localhost:5432/")
        });

        // This will create the database if it does not exist
        create_database(&postgresql_url, db_name).await?;

        // Now connect to your actual database
        let db_url = format!("{postgresql_url}{db_name}");
        let db = PgPoolOptions::new()
            .max_connections(20)
            .min_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .idle_timeout(Duration::from_secs(600))
            .max_lifetime(Duration::from_secs(1800))
            // Without row numbers, a large table is at least read from its start each time.
            .after_connect(|connection, _| {
                Box::pin(async move {
                    let set = sqlx::query("SET synchronize_seqscans = off");
                    if let Err(error) = set.execute(connection).await {
                        debug!("The server does not take synchronize_seqscans: {error}");
                    }
                    Ok(())
                })
            })
            .connect(&db_url)
            .await?;

        let postgresql_columns = if filename != crud_filename && !column_names.is_empty() {
            ensure_t_table_from_parquet(
                &filename,
                &crud_filename,
                &table_name,
                column_names,
                &db,
                insert_rows,
                &unique_columns,
                &optional_columns,
            )
            .await?
        } else {
            ensure_table_from_parquet(
                &filename,
                &table_name,
                &db,
                insert_rows,
                &unique_columns,
                &optional_columns,
            )
            .await?
        };

        let row_number = has_row_numbers(&table_name, &db)
            .await?
            .then(|| qident(ROW_NUMBER));

        let column_cache = Self::build_column_cache(&postgresql_columns);
        let quoted_table_name = qident(&table_name);
        let quoted_column_names = Self::build_quoted_column_names(&postgresql_columns);
        let query_templates = Self::build_query_templates(
            &quoted_table_name,
            &quoted_column_names,
            &postgresql_columns,
        );

        let postgresql_table = PostgreSQLTable {
            table_name,
            //postgresql_url,
            postgresql_columns,
            db,
            column_cache,
            quoted_table_name,
            quoted_column_names,
            query_templates,
            row_number,
        };

        Ok(postgresql_table)
    }

    /// Build pre-computed SQL query templates for frequently-used operations.
    /// These are constructed once at table initialization and reused to avoid
    /// repeated string allocations and to benefit from sqlx's statement caching.
    fn build_query_templates(
        quoted_table_name: &str,
        quoted_column_names: &[String],
        columns: &[PostgresSqlColumn],
    ) -> PreparedQueryTemplates {
        let all_cols = quoted_column_names.join(", ");
        let num_cols = columns.len();

        // SELECT {all_cols} FROM {table}
        let select_all = format!("SELECT {} FROM {}", all_cols, quoted_table_name);

        // SELECT {all_cols} FROM {table} LIMIT 1 OFFSET $1
        let select_row_by_offset = format!(
            "SELECT {} FROM {} LIMIT 1 OFFSET $1",
            all_cols, quoted_table_name
        );

        // SELECT COUNT(*) FROM {table}
        let count_rows = format!("SELECT COUNT(*) FROM {}", quoted_table_name);

        // INSERT INTO {table} ({cols}) VALUES ({placeholders})
        let placeholders = generate_placeholders(num_cols);
        let insert_row = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quoted_table_name, all_cols, placeholders
        );

        // UPDATE {table} SET {col=$n, ...} WHERE {id_col} = ${n+1}
        let set_clause: String = quoted_column_names
            .iter()
            .enumerate()
            .skip(1) // skip ID column
            .map(|(idx, quoted_name)| format!("{} = ${}", quoted_name, idx))
            .collect::<Vec<_>>()
            .join(", ");
        let id_placeholder = num_cols;
        let update_row = format!(
            "UPDATE {} SET {} WHERE {} = ${}",
            quoted_table_name, set_clause, quoted_column_names[0], id_placeholder
        );

        // DELETE FROM {table} WHERE {id_col} = $1
        let delete_row = format!(
            "DELETE FROM {} WHERE {} = $1",
            quoted_table_name, quoted_column_names[0]
        );

        // SELECT {all_cols} FROM {table} WHERE {id_col} = $1
        let read_row = format!(
            "SELECT {} FROM {} WHERE {} = $1",
            all_cols, quoted_table_name, quoted_column_names[0]
        );

        PreparedQueryTemplates {
            select_all: select_all.into(),
            select_row_by_offset: select_row_by_offset.into(),
            count_rows: count_rows.into(),
            insert_row: insert_row.into(),
            update_row: update_row.into(),
            delete_row: delete_row.into(),
            read_row: read_row.into(),
        }
    }

    /// Build a HashMap from column names to their indices for O(1) lookups
    fn build_column_cache(columns: &[PostgresSqlColumn]) -> HashMap<String, usize> {
        columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.column_name.clone(), i))
            .collect()
    }

    /// Build pre-computed quoted column names to avoid repeated allocations
    fn build_quoted_column_names(columns: &[PostgresSqlColumn]) -> Vec<String> {
        columns.iter().map(|c| qident(&c.column_name)).collect()
    }

    /// Get the cached quoted column name by column name, or compute it if not cached
    /// (for columns that may not be in our schema, like user-provided column names)
    fn get_quoted_column_name(&self, column_name: &str) -> String {
        if let Some(&idx) = self.column_cache.get(column_name) {
            self.quoted_column_names[idx].clone()
        } else {
            // Fallback for columns not in our cache (e.g., user-provided names)
            qident(column_name)
        }
    }

    /// Get the cached quoted table name
    #[inline]
    fn get_quoted_table_name(&self) -> &str {
        &self.quoted_table_name
    }

    fn column_by_column_name(&self, column_name: &str) -> Option<PostgresSqlColumn> {
        self.column_cache
            .get(column_name)
            .map(|&i| self.postgresql_columns[i].clone())
    }

    /// Returns a mapping of column names to their abstract column types.
    ///
    /// This method provides column type information needed for building SQL WHERE
    /// clauses with the `Condition` type from `codcel_table_engine`. The returned
    /// types are abstract representations that map to PostgreSQL's native types.
    ///
    /// # Returns
    ///
    /// A [`HashMap`] where keys are column names and values are the corresponding
    /// [`ColumnType`] enum variants.
    pub fn get_abstract_column_types(&self) -> HashMap<String, ColumnType> {
        let mut column_types: HashMap<String, ColumnType> = HashMap::new();
        for col in &self.postgresql_columns {
            column_types.insert(
                col.column_name.clone(),
                match pg_type_to_column_type(&col.sql_type) {
                    ColumnType::Text if col.is_only_text => ColumnType::OnlyText,
                    column_type => column_type,
                },
            );
        }
        column_types
    }

    // New helper that always binds as Option<T>
    fn bind_value_for_col_type_nullable(
        &self,
        args: &mut PgArguments,
        col_type: &PostgreSqlColumnType,
        value: &Value,
        value_format: &ValueFormat,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        match col_type {
            PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                if value.is_none() {
                    let v: Option<i32> = None;
                    let _ = args.add(v);
                } else {
                    let v = value.i32(value_format)?;
                    let _ = args.add(Some(v));
                }
            }
            PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                if value.is_none() {
                    let v: Option<f64> = None;
                    let _ = args.add(v);
                } else {
                    let v = value.f64(value_format)?;
                    let _ = args.add(Some(v));
                }
            }
            PostgreSqlColumnType::Boolean => {
                if value.is_none() {
                    let v: Option<bool> = None;
                    let _ = args.add(v);
                } else {
                    let v = value.bool(value_format)?;
                    let _ = args.add(Some(v));
                }
            }
            PostgreSqlColumnType::Text => {
                if value.is_none() {
                    let v: Option<String> = None;
                    let _ = args.add(v);
                } else {
                    let v = value.string(value_format)?;
                    let _ = args.add(Some(v));
                }
            }
            PostgreSqlColumnType::Bytea => {
                if value.is_none() {
                    let v: Option<Vec<u8>> = None;
                    let _ = args.add(v);
                } else {
                    let v = value.string(value_format)?;
                    let bytes = v.into_bytes();
                    let _ = args.add(Some(bytes));
                }
            }
            // Your schema treats these as numeric f64; keep that mapping consistent.
            PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                if value.is_none() {
                    let v: Option<f64> = None;
                    let _ = args.add(v);
                } else {
                    let v = value.f64(value_format)?;
                    let _ = args.add(Some(v));
                }
            }
        }
        Ok(())
    }

    /// Replace the existing binder to use the nullable helper above.
    fn bind_non_id_values(
        &self,
        args: &mut PgArguments,
        values: &[Value],
        value_format: &ValueFormat,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        for (i, col) in self.postgresql_columns.iter().enumerate().skip(1) {
            let value = &values[i - 1];
            self.bind_value_for_col_type_nullable(args, &col.sql_type, value, value_format)?;
        }
        Ok(())
    }

    fn get_add_row_arguments(
        &self,
        values: &[Value],
        value_format: &ValueFormat,
        id: &str,
    ) -> Result<PgArguments, Box<dyn Error + Send + Sync>> {
        let mut args = PgArguments::default();
        args.reserve(self.postgresql_columns.len(), 0);

        // First placeholder is the ID
        let _ = args.add(&id);

        // Then all non-ID values in order
        self.bind_non_id_values(&mut args, values, value_format)?;

        Ok(args)
    }

    /// The `ORDER BY` that gives the rows in the table's order.
    fn in_row_order(&self) -> String {
        self.row_number
            .as_ref()
            .map_or_else(String::new, |number| format!(" ORDER BY {number}"))
    }

    /// The `ORDER BY` of a query, in the table's order where that leaves rows equal.
    fn with_row_order(&self, order_clause: String) -> String {
        match &self.row_number {
            Some(number) => {
                if order_clause.is_empty() {
                    self.in_row_order()
                } else {
                    format!("{order_clause}, {number}")
                }
            }
            _ => order_clause,
        }
    }

    /// The query for the position in the table (from 1) of the first row that `condition` and `order`
    /// give. The row numbers have gaps, so the rows up to it are counted.
    fn position_query(&self, number: &str, condition: &str, order: &str) -> String {
        let table = self.get_quoted_table_name();
        format!("SELECT (SELECT COUNT(*) FROM {table} AS counted WHERE counted.{number} <= found.{number}) FROM (SELECT {number} FROM {table} WHERE {condition} ORDER BY {order} LIMIT 1) AS found")
    }

    /// The query for the row an XLOOKUP or XMATCH finds in a column, reading `select` from it: the
    /// first match, or the last when searching last to first. `None` when nothing can match.
    fn search_query(
        &self,
        select: &str,
        lookup_value: &str,
        search_column: &str,
        match_mode: Option<i32>,
        search_mode: Option<i32>,
        value_format: &ValueFormat,
    ) -> Result<Option<String>, Box<dyn Error + Send + Sync>> {
        let column = self.column_by_column_name(search_column).ok_or_else(|| {
            format!(
                "XLOOKUP: Column {search_column} does not exist for table {}",
                self.table_name
            )
        })?;
        let table = self.get_quoted_table_name();
        let condition = search_condition(
            lookup_value,
            &self.get_quoted_column_name(search_column),
            &column.sql_type,
            table,
            match_mode.unwrap_or(X_MATCH_MODE_EXACT),
            value_format,
        );
        let order = if search_mode == Some(X_SEARCH_MODE_REVERSE) {
            "DESC"
        } else {
            "ASC"
        };
        Ok(condition.map(|condition| match &self.row_number {
            Some(number) if select == ROW_POSITION => {
                self.position_query(number, &condition, &format!("{number} {order}"))
            }
            Some(number) => format!(
                "SELECT {select} FROM {table} WHERE {condition} ORDER BY {number} {order} LIMIT 1"
            ),
            None => format!("SELECT {select} FROM (SELECT ROW_NUMBER() OVER () AS {ROW_POSITION}, * FROM {table}) AS numbered WHERE {condition} ORDER BY {ROW_POSITION} {order} LIMIT 1"),
        }))
    }

    /// The cells of a row (1-based) in `columns`. A text cell without a value is stored as an empty
    /// text, and is a blank here.
    async fn row_cells(
        &self,
        columns: &str,
        row: u32,
    ) -> Result<Vec<Value>, Box<dyn Error + Send + Sync>> {
        // The range can go on after the table's last column, where the cells are blank.
        let names: Vec<&str> = columns.split(',').map(str::trim).collect();
        let in_table = names
            .iter()
            .take_while(|name| self.column_by_column_name(name).is_some())
            .count()
            .max(1);
        let sql_query = format!(
            "SELECT {} FROM {}{} LIMIT 1 OFFSET $1",
            quote_columns(&names[..in_table].join(",")),
            self.get_quoted_table_name(),
            self.in_row_order()
        );
        let found = sqlx::query(AssertSqlSafe(sql_query))
            .bind(i64::from(row.saturating_sub(1)))
            .fetch_optional(&self.db)
            .await?;
        if found.is_none() {
            return Ok(vec![]);
        }
        names
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if index >= in_table {
                    return Ok(Value::None);
                }
                let cell = self.get_value_at_column_name_pos(&found, column, index)?;
                Ok(match cell {
                    Value::String(text) if text.is_empty() => Value::None,
                    cell => cell,
                })
            })
            .collect()
    }

    fn get_value_at_column_name_pos(
        &self,
        row: &Option<PgRow>,
        column_name: &str,
        pos: usize,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if let Some(row) = row {
            if let Some(column) = self.column_by_column_name(column_name) {
                return match column.sql_type {
                    PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                        let v: Option<i32> = row.try_get(pos)?;
                        match v {
                            Some(val) => Ok(Value::I32(val)),
                            _ => Ok(Value::OptionI32(None)),
                        }
                    }
                    PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                        let v: Option<f64> = row.try_get(pos)?;
                        match v {
                            Some(val) => Ok(Value::F64(val)),
                            None => Ok(Value::OptionF64(None)),
                        }
                    }
                    PostgreSqlColumnType::Boolean => {
                        let v: Option<bool> = row.try_get(pos)?;
                        match v {
                            Some(val) => Ok(Value::Bool(val)),
                            None => Ok(Value::OptionBool(None)),
                        }
                    }
                    PostgreSqlColumnType::Text => {
                        let v: Option<String> = row.try_get(pos)?;
                        Ok(match v {
                            Some(val) => column.text(val),
                            None => Value::OptionString(None),
                        })
                    }
                    PostgreSqlColumnType::Bytea => {
                        let v: Option<Vec<u8>> = row.try_get(pos)?;
                        Ok(match v {
                            Some(bytes) => {
                                let s = String::from_utf8_lossy(&bytes).into_owned();
                                Value::String(s)
                            }
                            None => Value::OptionString(None),
                        })
                    }
                    PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                        let v: Option<f64> = row.try_get(pos)?;
                        Ok(match v {
                            Some(val) => Value::F64(val),
                            None => Value::OptionF64(None),
                        })
                    }
                };
            }
        }

        Ok(Value::None)
    }
}

#[async_trait]
impl CodcelTable for PostgreSQLTable {
    fn is_only_text(&self, column: &str) -> bool {
        self.postgresql_columns
            .iter()
            .any(|info| info.is_only_text && info.column_name == column)
    }

    /// Performs a vertical lookup (VLOOKUP) operation on the table.
    ///
    /// Searches for `lookup_value` in the `search_column_index` column and returns
    /// the corresponding value from `result_column_index` column. Similar to Excel's
    /// VLOOKUP function.
    ///
    /// # Arguments
    ///
    /// * `lookup_value` - The value to search for (as a string)
    /// * `result_column_index` - Name of the column to return results from
    /// * `search_column_index` - Name of the column to search in
    /// * `range` - If `Some(true)`, uses range lookup (`<=` comparison); if `None` or `Some(false)`, uses exact match
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The value from `result_column_index` in the matching row.
    ///
    /// # Errors
    ///
    /// Returns an error if the lookup value is not found in the search column.
    #[allow(clippy::too_many_arguments)]
    async fn v_lookup(
        &self,
        lookup_value: &str,
        result_column_index: &str,
        search_column_index: &str,
        range: Option<bool>,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        let range = range.unwrap_or(true);
        let operator = if range { "<=" } else { "=" };
        let quoted_result_col = self.get_quoted_column_name(result_column_index);
        let quoted_search_col = self.get_quoted_column_name(search_column_index);
        let quoted_table = self.get_quoted_table_name();
        let is_number = lookup_value.parse::<f64>().is_ok_and(f64::is_finite);
        // Excel compares text without its case.
        let is_text = self
            .column_by_column_name(search_column_index)
            .is_some_and(|column| matches!(column.sql_type, PostgreSqlColumnType::Text));
        let (search_cell, lookup) = if is_text && !is_number {
            (format!("UPPER({quoted_search_col})"), "UPPER($1)")
        } else {
            (quoted_search_col.clone(), "$1")
        };

        // The first row that is equal, or the last of the nearest ones.
        let order = match (&self.row_number, range) {
            (Some(number), false) => number.clone(),
            (Some(number), true) => format!("{search_cell} DESC, {number} DESC"),
            (None, _) => format!("{search_cell} DESC"),
        };

        // Try to parse the lookup value as a number first
        let sql_query = if is_number {
            format!(
                "SELECT {} FROM {} WHERE CAST({} AS FLOAT) {} CAST($1 AS FLOAT) ORDER BY {} LIMIT 1",
                quoted_result_col, quoted_table, quoted_search_col, operator, order
            )
        } else {
            format!(
                "SELECT {} FROM {} WHERE {} {} {} ORDER BY {} LIMIT 1",
                quoted_result_col, quoted_table, search_cell, operator, lookup, order
            )
        };

        let mut args = PgArguments::default();
        args.reserve(1, 0);
        let _ = args.add(lookup_value);

        let row = sqlx::query_with(AssertSqlSafe(sql_query), args)
            .fetch_optional(&self.db)
            .await?;

        let mut response_value = self.get_value_at_column_name_pos(&row, result_column_index, 0)?;

        response_value = PostgreSQLTable::apply_table_functions_to_value(
            response_value,
            table_functions,
            input,
            value_format,
        )
        .await;

        if !response_value.is_none() {
            Ok(response_value)
        } else {
            Err(format!(
                "#N/A VLOOKUP: Search value {lookup_value} does not exist at column {:} for table {}",
                result_column_index, self.table_name
            )
            .into())
        }
    }

    /// Finds the position of a value in a column or row (MATCH function).
    ///
    /// When `row == 0`, performs a vertical search in the specified column and returns
    /// the 1-based row index. When `row > 0`, performs a horizontal search across
    /// the specified columns in that row and returns the 1-based column position.
    ///
    /// # Arguments
    ///
    /// * `match_value` - The value to search for
    /// * `match_type` - Match behavior:
    ///   - `-1`: Find smallest value >= match_value (data must be in descending order)
    ///   - `0`: Find exact match
    ///   - `1` (default): Find largest value <= match_value (data must be in ascending order)
    /// * `column` - Column name for vertical search, or comma-separated column names for horizontal search
    /// * `row` - Row number for horizontal search (0 for vertical search)
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The 1-based position of the match as `Value::I32`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * The column doesn't exist
    /// * The match value is not found
    /// * An invalid match_type is provided
    async fn match_table(
        &self,
        match_value: &str,
        match_type: Option<i32>,
        column: &str,
        row: u32,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        let match_type = match_type.unwrap_or(1);

        if match_type == 0 && match_value.contains(['*', '?', '~']) {
            // An exact MATCH takes wildcards, as an XMATCH with match mode 2 does.
            let mode = Some(X_MATCH_MODE_WILDCARD);
            return self
                .x_match(match_value, mode, None, column, row, value_format)
                .await;
        }

        if row == 0 {
            // Vertical column search: return the 1-based row index of the matched row
            let col = self.column_by_column_name(column).ok_or_else(|| {
                format!(
                    "MATCH: Column {column} does not exist for table {}",
                    self.table_name
                )
            })?;

            // Determine comparison operator and ordering
            let (op, dir) = match match_type {
                -1 => (">=", "ASC"),
                0 => ("=", "ASC"),
                1 => ("<=", "DESC"),
                _ => {
                    return Err(format!(
                        "MATCH: The match_type must be -1, 0 or 1.  {match_type} is not permitted"
                    )
                    .into())
                }
            };

            // Build comparison expressions depending on column type
            let quoted_col = self.get_quoted_column_name(column);
            let (lhs, rhs, order_col, bind_val) = match col.sql_type {
                PostgreSqlColumnType::Text => (
                    format!("UPPER({})", quoted_col),
                    "UPPER($1)".to_string(),
                    format!("UPPER({})", quoted_col),
                    match_value.to_string(),
                ),
                _ => (
                    format!("CAST({} AS FLOAT)", quoted_col),
                    "CAST($1 AS FLOAT)".to_string(),
                    quoted_col.clone(),
                    match_value.replace(&value_format.decimal_separator, "."),
                ),
            };

            let condition = format!("{lhs} {op} {rhs}");
            let number = self.row_number.as_deref().unwrap_or("rn");
            // Of equal cells Excel gives the last, but for match type -1 the first one that is
            // the value itself, as an exact match does.
            let order = match match_type {
                0 => number.to_string(),
                -1 => format!("{order_col} {dir}, CASE WHEN {lhs} = {rhs} THEN {number} ELSE -{number} END ASC"),
                _ => format!("{order_col} {dir}, {number} DESC"),
            };
            let sql_query = if self.row_number.is_some() {
                self.position_query(number, &condition, &order)
            } else {
                // Use a derived row number (rn) to emulate Parquet's c0
                format!(
                    "WITH s AS (SELECT ROW_NUMBER() OVER () AS rn, * FROM {}) SELECT rn FROM s WHERE {condition} ORDER BY {order} LIMIT 1",
                    self.get_quoted_table_name()
                )
            };

            let row_opt: Option<i64> = sqlx::query_scalar(AssertSqlSafe(sql_query))
                .bind(bind_val)
                .fetch_optional(&self.db)
                .await?;

            if let Some(rn) = row_opt {
                // Return as 1-based position
                return Ok(Value::I32(rn as i32));
            }
        } else {
            // Horizontal row search: the position within the selected columns on a given row
            let cells = self.row_cells(column, row).await?;
            let position = if match_type == 0 {
                match_in_row(match_value, cells, None, None, value_format)
            } else {
                approximate_match_in_row(match_value, cells, match_type < 0, value_format)
            };
            if let Some(position) = position {
                return Ok(Value::I32(position));
            }
        }

        Err(format!(
            "#N/A MATCH: Search value {match_value} does not exist for table {} and match type {}",
            self.table_name, match_type
        )
        .into())
    }

    /// Returns a value or range of values from the table by position (INDEX function).
    ///
    /// This function retrieves data from the table based on row and column indices,
    /// similar to Excel's INDEX function. It supports several access patterns:
    ///
    /// - `row=0, column=0`: Returns the entire table as an area
    /// - `row=0, column>0`: Returns an entire column as a vector
    /// - `row>0, column=0`: Returns an entire row as a vector
    /// - `row>0, column>0`: Returns a single cell value
    /// - `row>0, column=None`: Context-dependent (entire row if multiple rows exist, else cell)
    ///
    /// # Arguments
    ///
    /// * `row` - 1-based row index (0 for all rows)
    /// * `column` - 1-based column index, `Some(0)` for all columns, or `None` for context-dependent behavior
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// Depending on the arguments:
    /// - `Value::AreaValue` for entire table
    /// - `Value::VecValue` for entire row without a column, `Value::AreaValue` for column 0 and for entire column
    /// - Single `Value` for a specific cell
    ///
    /// # Errors
    ///
    /// Returns an error if the specified row or column position doesn't exist.
    async fn index(
        &self,
        row: i32,
        column: Option<i32>,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // A row is found by its position in the table's order (`in_row_order`).
        let col_idx = column.unwrap_or(-1);

        // Helper: obtain the list of "data" columns to mirror Parquet's generate_column_string()
        // If the first column is named "c0" (t_table mode), skip it for data operations.
        let data_cols: Vec<String> = if self
            .postgresql_columns
            .first()
            .map(|c| c.column_name.as_str() == "c0")
            .unwrap_or(false)
        {
            self.postgresql_columns
                .iter()
                .skip(1)
                .map(|c| c.column_name.clone())
                .collect()
        } else {
            self.postgresql_columns
                .iter()
                .map(|c| c.column_name.clone())
                .collect()
        };

        let data_cols_len = data_cols.len();
        // Quote all column names for SQL safety (use cached where available)
        let all_cols_quoted: Vec<String> = data_cols
            .iter()
            .map(|c| self.get_quoted_column_name(c))
            .collect();
        let all_cols_str = all_cols_quoted.join(", ");
        let quoted_table = self.get_quoted_table_name();

        // Case 1: Entire table (area)
        if row == 0 && col_idx == 0 {
            return self
                .select_all(&all_cols_str, table_functions, input, value_format)
                .await;
        }

        // Case 2: Row == 0 (return an entire column, or all cells as a flat vector)
        if row == 0 {
            if col_idx != -1 {
                // Return a single column by 1-based index
                if col_idx <= 0 || (col_idx as usize) > data_cols_len {
                    return Err(format!(
                        "#REF! Index: Row {row} and column {col_idx} position does not exist for table {}",
                        self.table_name
                    )
                    .into());
                }
                let col_name = &data_cols[(col_idx - 1) as usize];
                let quoted_col = self.get_quoted_column_name(col_name);
                let sql_query = format!(
                    "SELECT {col} FROM {tbl}{order}",
                    col = quoted_col,
                    tbl = quoted_table,
                    order = self.in_row_order()
                );
                let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
                    .fetch_all(&self.db)
                    .await?;

                // Map all rows for this single column
                let mut out: Vec<Value> = Vec::new();
                if let Some(col_meta) = self.column_by_column_name(col_name) {
                    // First collect all values (with error handling)
                    let mut raw_vals: Vec<Value> = Vec::with_capacity(rows.len());
                    for rowv in rows.into_iter() {
                        let val = match col_meta.sql_type {
                            PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                                let v: Option<i32> = rowv.try_get(0)?;
                                match v {
                                    Some(x) => Value::I32(x),
                                    None => Value::OptionI32(None),
                                }
                            }
                            PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                                let v: Option<f64> = rowv.try_get(0)?;
                                match v {
                                    Some(x) => Value::F64(x),
                                    None => Value::OptionF64(None),
                                }
                            }
                            PostgreSqlColumnType::Boolean => {
                                let v: Option<bool> = rowv.try_get(0)?;
                                match v {
                                    Some(x) => Value::Bool(x),
                                    None => Value::OptionBool(None),
                                }
                            }
                            PostgreSqlColumnType::Text => {
                                let v: Option<String> = rowv.try_get(0)?;
                                match v {
                                    Some(x) => col_meta.text(x),
                                    None => Value::OptionString(None),
                                }
                            }
                            PostgreSqlColumnType::Bytea => {
                                let v: Option<Vec<u8>> = rowv.try_get(0)?;
                                match v {
                                    Some(bytes) => {
                                        Value::String(String::from_utf8_lossy(&bytes).into_owned())
                                    }
                                    None => Value::OptionString(None),
                                }
                            }
                            PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                                let v: Option<f64> = rowv.try_get(0)?;
                                match v {
                                    Some(x) => Value::F64(x),
                                    None => Value::OptionF64(None),
                                }
                            }
                        };
                        raw_vals.push(val);
                    }
                    // Then apply table functions concurrently
                    out = stream::iter(raw_vals)
                        .map(|v| async {
                            PostgreSQLTable::apply_table_functions_to_value(
                                v,
                                table_functions,
                                input,
                                value_format,
                            )
                            .await
                        })
                        .buffered(10)
                        .collect()
                        .await;
                }

                if !out.is_empty() {
                    // Not a list, which functions such as TAKE read as one row.
                    return Ok(Value::AreaValue(
                        out.into_iter().map(|cell| vec![cell]).collect(),
                    ));
                }
            } else {
                // Return all cells as a flat vector (column-major), similar to Parquet's sql_query_responses
                if data_cols_len == 0 {
                    return Err("Index: No columns available".into());
                }
                let sql_query = format!(
                    "SELECT {cols} FROM {tbl}{order}",
                    cols = all_cols_str,
                    tbl = quoted_table,
                    order = self.in_row_order()
                );
                let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
                    .fetch_all(&self.db)
                    .await?;

                // Build a column-major flattened vector - first collect all values (with error handling)
                let mut raw_vals: Vec<Value> = Vec::with_capacity(rows.len() * data_cols_len);
                for (ci, col_name) in data_cols.iter().enumerate() {
                    if let Some(col_meta) = self.column_by_column_name(col_name) {
                        for rowv in rows.iter() {
                            let val = match col_meta.sql_type {
                                PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                                    let v: Option<i32> = rowv.try_get(ci)?;
                                    match v {
                                        Some(x) => Value::I32(x),
                                        None => Value::OptionI32(None),
                                    }
                                }
                                PostgreSqlColumnType::Real
                                | PostgreSqlColumnType::DoublePrecision => {
                                    let v: Option<f64> = rowv.try_get(ci)?;
                                    match v {
                                        Some(x) => Value::F64(x),
                                        None => Value::OptionF64(None),
                                    }
                                }
                                PostgreSqlColumnType::Boolean => {
                                    let v: Option<bool> = rowv.try_get(ci)?;
                                    match v {
                                        Some(x) => Value::Bool(x),
                                        None => Value::OptionBool(None),
                                    }
                                }
                                PostgreSqlColumnType::Text => {
                                    let v: Option<String> = rowv.try_get(ci)?;
                                    match v {
                                        Some(x) => col_meta.text(x),
                                        None => Value::OptionString(None),
                                    }
                                }
                                PostgreSqlColumnType::Bytea => {
                                    let v: Option<Vec<u8>> = rowv.try_get(ci)?;
                                    match v {
                                        Some(bytes) => Value::String(
                                            String::from_utf8_lossy(&bytes).into_owned(),
                                        ),
                                        None => Value::OptionString(None),
                                    }
                                }
                                PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                                    let v: Option<f64> = rowv.try_get(ci)?;
                                    match v {
                                        Some(x) => Value::F64(x),
                                        None => Value::OptionF64(None),
                                    }
                                }
                            };
                            raw_vals.push(val);
                        }
                    }
                }
                // Then apply table functions concurrently
                if !raw_vals.is_empty() {
                    let out: Vec<Value> = stream::iter(raw_vals)
                        .map(|v| async {
                            PostgreSQLTable::apply_table_functions_to_value(
                                v,
                                table_functions,
                                input,
                                value_format,
                            )
                            .await
                        })
                        .buffered(10)
                        .collect()
                        .await;
                    return Ok(Value::VecValue(out));
                }
            }
        }

        // Case 3: Column specified
        if col_idx != -1 {
            if col_idx == 0 {
                // Entire row at given row number using OFFSET/LIMIT (more efficient than ROW_NUMBER CTE)
                if data_cols_len == 0 {
                    return Err("Index: No columns available".into());
                }
                let sql_query = format!(
                    "SELECT {cols} FROM {tbl}{order} LIMIT 1 OFFSET $1",
                    cols = all_cols_str,
                    tbl = quoted_table,
                    order = self.in_row_order()
                );
                if let Some(rowv) = sqlx::query(AssertSqlSafe(sql_query))
                    .bind(row - 1) // Convert 1-based row to 0-based offset
                    .fetch_optional(&self.db)
                    .await?
                {
                    // First collect all values (with error handling)
                    let mut raw_vals: Vec<Value> = Vec::with_capacity(data_cols_len);
                    for (idx, col_name) in data_cols.iter().enumerate() {
                        let val = if let Some(col_meta) = self.column_by_column_name(col_name) {
                            match col_meta.sql_type {
                                PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                                    let v: Option<i32> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::I32(x),
                                        None => Value::OptionI32(None),
                                    }
                                }
                                PostgreSqlColumnType::Real
                                | PostgreSqlColumnType::DoublePrecision => {
                                    let v: Option<f64> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::F64(x),
                                        None => Value::OptionF64(None),
                                    }
                                }
                                PostgreSqlColumnType::Boolean => {
                                    let v: Option<bool> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::Bool(x),
                                        None => Value::OptionBool(None),
                                    }
                                }
                                PostgreSqlColumnType::Text => {
                                    let v: Option<String> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => col_meta.text(x),
                                        None => Value::OptionString(None),
                                    }
                                }
                                PostgreSqlColumnType::Bytea => {
                                    let v: Option<Vec<u8>> = rowv.try_get(idx)?;
                                    match v {
                                        Some(bytes) => Value::String(
                                            String::from_utf8_lossy(&bytes).into_owned(),
                                        ),
                                        None => Value::OptionString(None),
                                    }
                                }
                                PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                                    let v: Option<f64> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::F64(x),
                                        None => Value::OptionF64(None),
                                    }
                                }
                            }
                        } else {
                            let v: Option<String> = rowv.try_get(idx)?;
                            match v {
                                Some(x) => Value::String(x),
                                None => Value::OptionString(None),
                            }
                        };
                        raw_vals.push(val);
                    }
                    // Then apply table functions concurrently
                    let row_vals: Vec<Value> = stream::iter(raw_vals)
                        .map(|v| async {
                            PostgreSQLTable::apply_table_functions_to_value(
                                v,
                                table_functions,
                                input,
                                value_format,
                            )
                            .await
                        })
                        .buffered(10)
                        .collect()
                        .await;
                    return Ok(Value::AreaValue(vec![row_vals]));
                }
            } else {
                // Single cell: given (row, column) using OFFSET/LIMIT (more efficient than ROW_NUMBER CTE)
                if col_idx <= 0 || (col_idx as usize) > data_cols_len {
                    return Err(format!(
                        "#REF! Index: Row {row} and column {col_idx} position does not exist for table {}",
                        self.table_name
                    )
                    .into());
                }
                let col_name = &data_cols[(col_idx - 1) as usize];
                let quoted_col = self.get_quoted_column_name(col_name);
                let sql_query = format!(
                    "SELECT {col} FROM {tbl}{order} LIMIT 1 OFFSET $1",
                    col = quoted_col,
                    tbl = quoted_table,
                    order = self.in_row_order()
                );
                if let Some(rowv) = sqlx::query(AssertSqlSafe(sql_query))
                    .bind(row - 1) // Convert 1-based row to 0-based offset
                    .fetch_optional(&self.db)
                    .await?
                {
                    let val = self.get_value_at_column_name_pos(&Some(rowv), col_name, 0)?;
                    let val = PostgreSQLTable::apply_table_functions_to_value(
                        val,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await;
                    return Ok(val);
                }
            }
        } else {
            // Case 4: Column unspecified. Follow Parquet behavior:
            // If there are multiple rows, return the entire row at index `row`.
            // If there is only one row, treat `row` as the column index and return that cell from the first row.
            // Use pre-built query template for better prepared statement caching
            let count_rows_sql = Arc::clone(&self.query_templates.count_rows);
            let number_rows: i64 = sqlx::query_scalar(AssertSqlSafe(count_rows_sql))
                .fetch_one(&self.db)
                .await?;
            if number_rows > 1 {
                // Entire row using OFFSET/LIMIT (more efficient than ROW_NUMBER CTE)
                if data_cols_len == 0 {
                    return Err("Index: No columns available".into());
                }
                let sql_query = format!(
                    "SELECT {cols} FROM {tbl}{order} LIMIT 1 OFFSET $1",
                    cols = all_cols_str,
                    tbl = quoted_table,
                    order = self.in_row_order()
                );
                if let Some(rowv) = sqlx::query(AssertSqlSafe(sql_query))
                    .bind(row - 1) // Convert 1-based row to 0-based offset
                    .fetch_optional(&self.db)
                    .await?
                {
                    // First collect all values (with error handling)
                    let mut raw_vals: Vec<Value> = Vec::with_capacity(data_cols_len);
                    for (idx, col_name) in data_cols.iter().enumerate() {
                        let val = if let Some(col_meta) = self.column_by_column_name(col_name) {
                            match col_meta.sql_type {
                                PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                                    let v: Option<i32> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::I32(x),
                                        None => Value::OptionI32(None),
                                    }
                                }
                                PostgreSqlColumnType::Real
                                | PostgreSqlColumnType::DoublePrecision => {
                                    let v: Option<f64> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::F64(x),
                                        None => Value::OptionF64(None),
                                    }
                                }
                                PostgreSqlColumnType::Boolean => {
                                    let v: Option<bool> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::Bool(x),
                                        None => Value::OptionBool(None),
                                    }
                                }
                                PostgreSqlColumnType::Text => {
                                    let v: Option<String> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => col_meta.text(x),
                                        None => Value::OptionString(None),
                                    }
                                }
                                PostgreSqlColumnType::Bytea => {
                                    let v: Option<Vec<u8>> = rowv.try_get(idx)?;
                                    match v {
                                        Some(bytes) => Value::String(
                                            String::from_utf8_lossy(&bytes).into_owned(),
                                        ),
                                        None => Value::OptionString(None),
                                    }
                                }
                                PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                                    let v: Option<f64> = rowv.try_get(idx)?;
                                    match v {
                                        Some(x) => Value::F64(x),
                                        None => Value::OptionF64(None),
                                    }
                                }
                            }
                        } else {
                            let v: Option<String> = rowv.try_get(idx)?;
                            match v {
                                Some(x) => Value::String(x),
                                None => Value::OptionString(None),
                            }
                        };
                        raw_vals.push(val);
                    }
                    // Then apply table functions concurrently
                    let row_vals: Vec<Value> = stream::iter(raw_vals)
                        .map(|v| async {
                            PostgreSQLTable::apply_table_functions_to_value(
                                v,
                                table_functions,
                                input,
                                value_format,
                            )
                            .await
                        })
                        .buffered(10)
                        .collect()
                        .await;
                    return Ok(Value::VecValue(row_vals));
                }
            } else {
                // Only one row exists: use `row` as column index
                if row <= 0 || (row as usize) > data_cols_len {
                    return Err(format!(
                        "#REF! Index: Row {row} and column none position does not exist for table {}",
                        self.table_name
                    )
                    .into());
                }
                let col_name = &data_cols[(row - 1) as usize];
                let quoted_col = self.get_quoted_column_name(col_name);
                let sql_query = format!(
                    "SELECT {col} FROM {tbl} LIMIT 1",
                    col = quoted_col,
                    tbl = quoted_table
                );
                if let Some(rowv) = sqlx::query(AssertSqlSafe(sql_query))
                    .fetch_optional(&self.db)
                    .await?
                {
                    let val = self.get_value_at_column_name_pos(&Some(rowv), col_name, 0)?;
                    let val = PostgreSQLTable::apply_table_functions_to_value(
                        val,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await;
                    return Ok(val);
                }
            }
        }

        // If we reached here, no value was produced
        let col_desc = if col_idx != -1 {
            col_idx.to_string()
        } else {
            "none".to_string()
        };
        Err(format!(
            "#REF! Index: Row {row} and column {col} position does not exist for table {tbl}",
            col = col_desc,
            tbl = self.table_name
        )
        .into())
    }

    /// Performs a horizontal lookup (HLOOKUP) operation on the table.
    ///
    /// Searches for `lookup_value` in the first row of the specified columns and
    /// returns the value from the same column in the `row_index` row. Similar to
    /// Excel's HLOOKUP function.
    ///
    /// # Arguments
    ///
    /// * `lookup_value` - The value to search for in the first row
    /// * `row_index` - The 1-based row index from which to return the result
    /// * `range` - If `Some(true)`, uses approximate match; if `None` or `Some(false)`, uses exact match
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `column` - Comma-separated column names to search across
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The value from `row_index` in the column where the lookup value was found.
    ///
    /// # Errors
    ///
    /// Returns an error if the lookup value is not found in the first row.
    #[allow(clippy::too_many_arguments)]
    async fn h_lookup(
        &self,
        lookup_value: &str,
        row_index: i32,
        range: Option<bool>,
        table_functions: &TableFunctions,
        input: &Input,
        column: &str,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // Mirror Parquet implementation: find the matching column in the first row,
        // then return the value at (row_index, found_column)
        let range = range.unwrap_or(true);
        let match_type = if range { Some(1) } else { Some(0) };

        if let Ok(value) = self
            .match_table(lookup_value, match_type, column, 1, value_format)
            .await
        {
            if let Ok(found_column) = value.i32(value_format) {
                if let Ok(result) = self
                    .index(
                        row_index,
                        Some(found_column),
                        table_functions,
                        input,
                        value_format,
                    )
                    .await
                {
                    return Ok(result);
                }
            }
        }

        Err(format!(
            "#N/A HLOOKUP: Search value {lookup_value} does not exist at row {row_index} for table {}",
            self.table_name
        )
        .into())
    }

    /// Performs an extended lookup (XLOOKUP) operation with advanced matching options.
    ///
    /// XLOOKUP is a more powerful alternative to VLOOKUP and HLOOKUP, supporting
    /// multiple match modes and search directions. When `row == 0`, performs a
    /// vertical search; otherwise performs a horizontal search.
    ///
    /// # Arguments
    ///
    /// * `lookup_value` - The value to search for
    /// * `search_column` - Column name(s) to search in
    /// * `columns` - Column name(s) to return values from
    /// * `row` - Row number for horizontal search (0 for vertical search)
    /// * `if_not_found` - Optional value to return if no match is found
    /// * `match_mode` - Match behavior:
    ///   - `0`: Exact match (default)
    ///   - `1`: Exact match or next largest
    ///   - `-1`: Exact match or next smallest
    ///   - `2`: Wildcard match
    /// * `search_mode` - Search direction:
    ///   - `1`: Search first to last (default)
    ///   - `-1`: Search last to first
    ///   - `2`: Binary search ascending
    ///   - `-2`: Binary search descending
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The value(s) from the return columns in the matching row. Returns a single
    /// value if one column is specified, or `Value::VecValue` for multiple columns.
    ///
    /// # Errors
    ///
    /// Returns an error if no match is found and `if_not_found` is `None`.
    #[allow(clippy::too_many_arguments)]
    async fn x_lookup(
        &self,
        lookup_value: &str,
        search_column: &str,
        columns: &str,
        row: u32,
        if_not_found: Option<String>,
        match_mode: Option<i32>,
        search_mode: Option<i32>,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if row == 0 {
            // Vertical search
            if let Some(sql_query) = self.search_query(
                &quote_columns(columns),
                lookup_value,
                search_column,
                match_mode,
                search_mode,
                value_format,
            )? {
                let selected_cols: Vec<String> = columns
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();

                let row_opt = sqlx::query(AssertSqlSafe(sql_query))
                    .fetch_optional(&self.db)
                    .await?;
                if let Some(row) = row_opt {
                    return if selected_cols.len() == 1 {
                        let mut v =
                            self.get_value_at_column_name_pos(&Some(row), &selected_cols[0], 0)?;
                        v = PostgreSQLTable::apply_table_functions_to_value(
                            v,
                            table_functions,
                            input,
                            value_format,
                        )
                        .await;
                        Ok(v)
                    } else {
                        let row_wrap = Some(row);
                        // First collect all values (with error handling)
                        let values: Result<Vec<Value>, _> = selected_cols
                            .iter()
                            .enumerate()
                            .map(|(idx, col_name)| {
                                self.get_value_at_column_name_pos(&row_wrap, col_name, idx)
                            })
                            .collect();
                        let values = values?;
                        // Then apply table functions concurrently
                        let out_vals: Vec<Value> = stream::iter(values)
                            .map(|v| async {
                                PostgreSQLTable::apply_table_functions_to_value(
                                    v,
                                    table_functions,
                                    input,
                                    value_format,
                                )
                                .await
                            })
                            .buffered(10)
                            .collect()
                            .await;
                        Ok(Value::VecValue(out_vals))
                    };
                }
            }
        } else {
            // Horizontal search: the column found, without the row searched
            let position = match_in_row(
                lookup_value,
                self.row_cells(search_column, row).await?,
                match_mode,
                search_mode,
                value_format,
            );
            if let Some(position) = position {
                let column = columns
                    .split(',')
                    .nth(usize::try_from(position)?.saturating_sub(1))
                    .ok_or("#N/A XLOOKUP: Position not found")?
                    .trim();
                let sql_query = format!(
                    "SELECT {} FROM (SELECT ROW_NUMBER() OVER ({}) AS {ROW_POSITION}, * FROM {}) AS numbered WHERE {ROW_POSITION} <> $1 ORDER BY {ROW_POSITION}",
                    self.get_quoted_column_name(column),
                    self.in_row_order().trim_start(),
                    self.get_quoted_table_name()
                );
                let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
                    .bind(i64::from(row))
                    .fetch_all(&self.db)
                    .await?;
                let mut values: Vec<Value> = Vec::with_capacity(rows.len());
                for row in rows {
                    let value = self.get_value_at_column_name_pos(&Some(row), column, 0)?;
                    let value = PostgreSQLTable::apply_table_functions_to_value(
                        value,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await;
                    values.push(value);
                }
                return Ok(Value::VecValue(values));
            }
        }

        // Not found handling
        if let Some(not_found) = if_not_found {
            Ok(Value::String(not_found))
        } else {
            Err(format!(
                "#N/A XSEARCH: Search value {} does not exist for table {}",
                lookup_value, self.table_name
            )
            .into())
        }
    }

    /// Performs a standard lookup operation (LOOKUP function).
    ///
    /// This is a simplified lookup that finds the largest value less than or equal
    /// to the lookup value (equivalent to XLOOKUP with `match_mode = -1`).
    /// The search column must be sorted in ascending order.
    ///
    /// # Arguments
    ///
    /// * `lookup_value` - The value to search for
    /// * `search_column` - Column name(s) to search in
    /// * `columns` - Column name(s) to return values from
    /// * `row` - Row number for horizontal search (0 for vertical search)
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The value(s) from the return columns in the matching row.
    ///
    /// # Errors
    ///
    /// Returns an error if no match is found.
    #[allow(clippy::too_many_arguments)]
    async fn lookup(
        &self,
        lookup_value: &str,
        search_column: &str,
        columns: &str,
        row: u32,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // We are using x_lookup for lookup, consistent with ParquetTable implementation
        self.x_lookup(
            lookup_value,
            search_column,
            columns,
            row,
            None,
            Some(X_MATCH_MODE_EXACT_NEXT_SMALLEST),
            Some(X_SEARCH_MODE_REVERSE),
            table_functions,
            input,
            value_format,
        )
        .await
    }

    /// Performs an extended match (XMATCH) operation with advanced matching options.
    ///
    /// XMATCH is an enhanced version of MATCH that supports multiple match modes
    /// and search directions. When `row == 0`, performs a vertical search and
    /// returns the 1-based row index; otherwise performs a horizontal search
    /// and returns the 1-based column position.
    ///
    /// # Arguments
    ///
    /// * `match_value` - The value to search for
    /// * `match_mode` - Match behavior:
    ///   - `0`: Exact match (default)
    ///   - `1`: Exact match or next largest
    ///   - `-1`: Exact match or next smallest
    ///   - `2`: Wildcard match
    /// * `search_mode` - Search direction:
    ///   - `1`: Search first to last (default)
    ///   - `-1`: Search last to first
    ///   - `2`: Binary search ascending
    ///   - `-2`: Binary search descending
    /// * `column` - Column name for vertical search, or comma-separated column names for horizontal search
    /// * `row` - Row number for horizontal search (0 for vertical search)
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The 1-based position of the match as `Value::I32`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * The column doesn't exist
    /// * The match value is not found
    #[allow(clippy::too_many_arguments)]
    async fn x_match(
        &self,
        match_value: &str,
        match_mode: Option<i32>,
        search_mode: Option<i32>,
        column: &str,
        row: u32,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // Follow ParquetTable::x_match semantics adapted for PostgreSQL
        if row == 0 {
            // VERTICAL COLUMN SEARCH: return the 1-based row index (like c0 in Parquet)
            if let Some(sql_query) = self.search_query(
                ROW_POSITION,
                match_value,
                column,
                match_mode,
                search_mode,
                value_format,
            )? {
                let position: Option<i64> = sqlx::query_scalar(AssertSqlSafe(sql_query))
                    .fetch_optional(&self.db)
                    .await?;
                if let Some(position) = position {
                    return Ok(Value::I32(position as i32));
                }
            }

            return Err(format!(
                "#N/A XMATCH: Search value {match_value} does not exist for table {}",
                self.table_name
            )
            .into());
        }

        let cells = self.row_cells(column, row).await?;
        match_in_row(match_value, cells, match_mode, search_mode, value_format)
            .map(Value::I32)
            .ok_or_else(|| {
                format!(
                    "#N/A XMATCH: Search value {match_value} does not exist for table {}",
                    self.table_name
                )
                .into()
            })
    }

    /// Filters table rows based on a condition (FILTER function).
    ///
    /// Returns all rows that match the specified condition. The condition is
    /// converted to a SQL WHERE clause for efficient server-side filtering.
    ///
    /// # Arguments
    ///
    /// * `condition` - The filter condition to apply (converted to SQL WHERE clause)
    /// * `if_empty` - Value to return if no rows match (empty: the `#CALC!` error)
    /// * `columns` - Comma-separated column names to include in the result
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `value_format` - Format settings for value conversion and condition parsing
    ///
    /// # Returns
    ///
    /// A `Value::AreaValue` containing the filtered rows and selected columns.
    /// If no rows match and `if_empty` is not empty, returns `Value::String(if_empty)`.
    /// If no rows match and `if_empty` is empty, returns the `#CALC!` error, as Excel does.
    ///
    /// # Errors
    ///
    /// Returns an error if the condition cannot be converted to valid SQL.
    #[allow(clippy::too_many_arguments)]
    async fn filter(
        &self,
        condition: Condition,
        if_empty: &str,
        columns: &str,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // Build a column_types map using the abstract ColumnType
        let column_types = self.get_abstract_column_types();

        // Quote identifiers for SQL safety
        let quoted_columns = quote_columns(columns);
        let quoted_table = self.get_quoted_table_name();

        let where_condition = condition.condition(&column_types, value_format)?;
        let order = self.in_row_order();
        let sql_query =
            format!("SELECT {quoted_columns} FROM {quoted_table} WHERE {where_condition}{order}");

        // Execute query and collect all rows
        let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
            .fetch_all(&self.db)
            .await?;

        // Prepare list of selected columns to know how to map result types by name
        let selected_cols: Vec<String> = columns
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let mut area: Vec<Vec<Value>> = Vec::with_capacity(rows.len());

        for row in rows.into_iter() {
            let mut row_vals: Vec<Value> = Vec::with_capacity(selected_cols.len());
            for (idx, col_name) in selected_cols.iter().enumerate() {
                if let Some(col) = self.column_by_column_name(col_name) {
                    match col.sql_type {
                        PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                            let v: Option<i32> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::I32(x),
                                None => Value::OptionI32(None),
                            });
                        }
                        PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                        PostgreSqlColumnType::Boolean => {
                            let v: Option<bool> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::Bool(x),
                                None => Value::OptionBool(None),
                            });
                        }
                        PostgreSqlColumnType::Text => {
                            let v: Option<String> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => col.text(x),
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Bytea => {
                            let v: Option<Vec<u8>> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(bytes) => {
                                    Value::String(String::from_utf8_lossy(&bytes).into_owned())
                                }
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                    }
                } else {
                    // Fallback: try string
                    let v: Option<String> = row.try_get(idx)?;
                    row_vals.push(match v {
                        Some(x) => Value::String(x),
                        None => Value::OptionString(None),
                    });
                }
            }

            // Apply table functions concurrently if any cell contains a special marker "*F*<fn_name>"
            let processed_row: Vec<Value> = stream::iter(row_vals)
                .map(|v| async {
                    PostgreSQLTable::apply_table_functions_to_value(
                        v,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await
                })
                .buffered(10)
                .collect()
                .await;

            area.push(processed_row);
        }

        if !area.is_empty() {
            Ok(Value::AreaValue(area))
        } else if if_empty.is_empty() {
            // Excel: nothing matches and no if_empty is #CALC!
            Err(filter_no_match_error())
        } else {
            Ok(Value::String(if_empty.to_string()))
        }
    }

    /// Selects all rows from the table for the specified columns.
    ///
    /// Returns all data from the table for the given columns without any filtering.
    /// This is equivalent to a `SELECT columns FROM table` SQL query.
    ///
    /// # Arguments
    ///
    /// * `columns` - Comma-separated column names to select (should be pre-quoted)
    /// * `table_functions` - Optional table functions for dynamic value resolution
    /// * `input` - Input context for table function evaluation
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// A `Value::AreaValue` containing all rows with the selected columns.
    ///
    /// # Errors
    ///
    /// Returns an error if no values are found in the table.
    async fn select_all(
        &self,
        columns: &str,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // Build and execute a simple SELECT without WHERE, similar to ParquetTable::select_all
        // Note: columns are expected to be pre-quoted by caller
        let quoted_table = self.get_quoted_table_name();
        let order = self.in_row_order();
        let sql_query = format!("SELECT {columns} FROM {quoted_table}{order}");

        // Execute query and collect all rows
        let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
            .fetch_all(&self.db)
            .await?;

        // Prepare list of selected columns to know how to map result types by name
        let selected_cols: Vec<String> = columns
            .split(',')
            .map(|s| s.trim().trim_matches('"').to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let mut area: Vec<Vec<Value>> = Vec::with_capacity(rows.len());

        for row in rows.into_iter() {
            let mut row_vals: Vec<Value> = Vec::with_capacity(selected_cols.len());
            for (idx, col_name) in selected_cols.iter().enumerate() {
                if let Some(col) = self.column_by_column_name(col_name) {
                    match col.sql_type {
                        PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                            let v: Option<i32> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::I32(x),
                                None => Value::OptionI32(None),
                            });
                        }
                        PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                        PostgreSqlColumnType::Boolean => {
                            let v: Option<bool> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::Bool(x),
                                None => Value::OptionBool(None),
                            });
                        }
                        PostgreSqlColumnType::Text => {
                            let v: Option<String> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => col.text(x),
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Bytea => {
                            let v: Option<Vec<u8>> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(bytes) => {
                                    Value::String(String::from_utf8_lossy(&bytes).into_owned())
                                }
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                    }
                } else {
                    // Fallback: try string
                    let v: Option<String> = row.try_get(idx)?;
                    row_vals.push(match v {
                        Some(x) => Value::String(x),
                        None => Value::OptionString(None),
                    });
                }
            }

            // Apply table functions concurrently if any cell contains a special marker "*F*<fn_name>"
            let processed_row: Vec<Value> = stream::iter(row_vals)
                .map(|v| async {
                    PostgreSQLTable::apply_table_functions_to_value(
                        v,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await
                })
                .buffered(10)
                .collect()
                .await;

            area.push(processed_row);
        }

        // A table can have no rows: it starts so, and rows are deleted.
        Ok(Value::AreaValue(area))
    }

    #[allow(clippy::too_many_arguments)]
    async fn filter_with_modifiers(
        &self,
        condition: Condition,
        if_empty: &str,
        columns: &str,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
        modifiers: &SqlModifiers,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if modifiers.is_empty() {
            return self
                .filter(
                    condition,
                    if_empty,
                    columns,
                    table_functions,
                    input,
                    value_format,
                )
                .await;
        }

        let column_types = self.get_abstract_column_types();
        let quoted_table = self.get_quoted_table_name();
        let where_condition = condition.condition(&column_types, value_format)?;

        let selected_cols: Vec<String> = columns
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let (order_clause, limit_clause) = build_modifier_clauses(modifiers, &selected_cols);

        // Aggregate query: returns a single scalar value
        if let Some(ref agg) = modifiers.aggregate {
            let select_expr = aggregate_select(agg, &selected_cols, &column_types, true);
            let sql_query = format!(
                "SELECT {} FROM {} WHERE {}",
                select_expr, quoted_table, where_condition
            );
            let row: PgRow = sqlx::query(AssertSqlSafe(sql_query))
                .fetch_one(&self.db)
                .await?;
            let result: Option<f64> = row.try_get(0)?;
            return Ok(Value::F64(result.unwrap_or(0.0)));
        }

        // Non-aggregate query with modifiers (DISTINCT, ORDER BY, LIMIT)
        let quoted_columns = quote_columns(columns);
        let order_clause = self.with_row_order(order_clause);
        let sql_query = format!(
            "SELECT {quoted_columns} FROM {quoted_table} WHERE {where_condition}{order_clause}{limit_clause}"
        );

        let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
            .fetch_all(&self.db)
            .await?;

        let mut area: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        for row in rows.into_iter() {
            let mut row_vals: Vec<Value> = Vec::with_capacity(selected_cols.len());
            for (idx, col_name) in selected_cols.iter().enumerate() {
                if let Some(col) = self.column_by_column_name(col_name) {
                    match col.sql_type {
                        PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                            let v: Option<i32> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::I32(x),
                                None => Value::OptionI32(None),
                            });
                        }
                        PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                        PostgreSqlColumnType::Boolean => {
                            let v: Option<bool> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::Bool(x),
                                None => Value::OptionBool(None),
                            });
                        }
                        PostgreSqlColumnType::Text => {
                            let v: Option<String> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => col.text(x),
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Bytea => {
                            let v: Option<Vec<u8>> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(bytes) => {
                                    Value::String(String::from_utf8_lossy(&bytes).into_owned())
                                }
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                    }
                } else {
                    let v: Option<String> = row.try_get(idx)?;
                    row_vals.push(match v {
                        Some(x) => Value::String(x),
                        None => Value::OptionString(None),
                    });
                }
            }

            let processed_row: Vec<Value> = stream::iter(row_vals)
                .map(|v| async {
                    PostgreSQLTable::apply_table_functions_to_value(
                        v,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await
                })
                .buffered(10)
                .collect()
                .await;

            area.push(processed_row);
        }

        if !area.is_empty() {
            modifiers.arranged(Value::AreaValue(area), value_format)
        } else if if_empty.is_empty() {
            // Excel: nothing matches and no if_empty is #CALC!
            Err(filter_no_match_error())
        } else {
            Ok(Value::String(if_empty.to_string()))
        }
    }

    async fn totals_by_value(
        &self,
        columns: &[(&str, Vec<Value>)],
        total: Option<&str>,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Option<Vec<Vec<Value>>>, Box<dyn Error + Send + Sync>> {
        let column_types = self.get_abstract_column_types();
        // A cell of another type may be one to skip, or an error.
        let is_numeric =
            |column: &str| column_types.get(column).is_some_and(ColumnType::is_numeric);
        if total.is_some_and(|total| !is_numeric(total)) {
            return Ok(None);
        }
        let mut cells = Vec::with_capacity(columns.len());
        let mut condition_columns = Vec::with_capacity(columns.len());
        for (name, conditions) in columns {
            let (Some(column), Some(column_type)) =
                (self.column_by_column_name(name), column_types.get(*name))
            else {
                return Ok(None);
            };
            if !can_total_by(column_type) {
                return Ok(None);
            }
            cells.push(column);
            condition_columns.push(ConditionColumn {
                name: qident(name),
                column_type,
                conditions,
            });
        }
        let sql_query = totals_by_value_query(
            &condition_columns,
            total.map(qident).as_deref(),
            self.get_quoted_table_name(),
            value_format,
        );
        let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
            .fetch_all(&self.db)
            .await?;
        let mut totals = Vec::with_capacity(rows.len());
        for row in rows {
            let mut values = Vec::with_capacity(columns.len() + TOTAL_CELLS);
            for (index, (cells, column)) in cells.iter().zip(&condition_columns).enumerate() {
                let value = if column.column_type.is_numeric() {
                    row.try_get::<Option<f64>, _>(index)?.map(Value::F64)
                } else if column.column_type.is_text() {
                    row.try_get::<Option<String>, _>(index)?
                        .map(|text| cells.text(text))
                } else {
                    row.try_get::<Option<bool>, _>(index)?.map(Value::Bool)
                };
                let value = PostgreSQLTable::apply_table_functions_to_value(
                    value.unwrap_or(Value::None),
                    table_functions,
                    input,
                    value_format,
                )
                .await;
                values.push(value);
            }
            for index in columns.len()..columns.len() + TOTAL_CELLS {
                let number = row.try_get::<Option<f64>, _>(index)?;
                values.push(number.map_or(Value::None, Value::F64));
            }
            totals.push(values);
        }
        Ok(Some(totals))
    }

    async fn select_all_with_modifiers(
        &self,
        columns: &str,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
        modifiers: &SqlModifiers,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if modifiers.is_empty() {
            return self
                .select_all(columns, table_functions, input, value_format)
                .await;
        }

        let quoted_table = self.get_quoted_table_name();

        let selected_cols: Vec<String> = columns
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let (order_clause, limit_clause) = build_modifier_clauses(modifiers, &selected_cols);

        // Aggregate query
        if let Some(ref agg) = modifiers.aggregate {
            let column_types = self.get_abstract_column_types();
            let select_expr = aggregate_select(agg, &selected_cols, &column_types, false);
            let sql_query = format!("SELECT {} FROM {}", select_expr, quoted_table);
            let row: PgRow = sqlx::query(AssertSqlSafe(sql_query))
                .fetch_one(&self.db)
                .await?;
            let result: Option<f64> = row.try_get(0)?;
            if let (None, Some(none)) = (result, agg.of_no_numbers()) {
                return none;
            }
            return Ok(Value::F64(result.unwrap_or(0.0)));
        }

        let quoted_columns = quote_columns(columns);
        let order_clause = self.with_row_order(order_clause);
        let sql_query =
            format!("SELECT {quoted_columns} FROM {quoted_table}{order_clause}{limit_clause}");

        let rows: Vec<PgRow> = sqlx::query(AssertSqlSafe(sql_query))
            .fetch_all(&self.db)
            .await?;

        let mut area: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        for row in rows.into_iter() {
            let mut row_vals: Vec<Value> = Vec::with_capacity(selected_cols.len());
            for (idx, col_name) in selected_cols.iter().enumerate() {
                if let Some(col) = self.column_by_column_name(col_name) {
                    match col.sql_type {
                        PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                            let v: Option<i32> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::I32(x),
                                None => Value::OptionI32(None),
                            });
                        }
                        PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                        PostgreSqlColumnType::Boolean => {
                            let v: Option<bool> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::Bool(x),
                                None => Value::OptionBool(None),
                            });
                        }
                        PostgreSqlColumnType::Text => {
                            let v: Option<String> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => col.text(x),
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Bytea => {
                            let v: Option<Vec<u8>> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(bytes) => {
                                    Value::String(String::from_utf8_lossy(&bytes).into_owned())
                                }
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                            let v: Option<f64> = row.try_get(idx)?;
                            row_vals.push(match v {
                                Some(x) => Value::F64(x),
                                None => Value::OptionF64(None),
                            });
                        }
                    }
                } else {
                    let v: Option<String> = row.try_get(idx)?;
                    row_vals.push(match v {
                        Some(x) => Value::String(x),
                        None => Value::OptionString(None),
                    });
                }
            }

            let processed_row: Vec<Value> = stream::iter(row_vals)
                .map(|v| async {
                    PostgreSQLTable::apply_table_functions_to_value(
                        v,
                        table_functions,
                        input,
                        value_format,
                    )
                    .await
                })
                .buffered(10)
                .collect()
                .await;

            area.push(processed_row);
        }

        if !area.is_empty() {
            modifiers.arranged(Value::AreaValue(area), value_format)
        } else {
            Err("ALL: No values found".into())
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn x_lookup_with_modifiers(
        &self,
        lookup_value: &str,
        search_column: &str,
        columns: &str,
        row: u32,
        if_not_found: Option<String>,
        match_mode: Option<i32>,
        search_mode: Option<i32>,
        table_functions: &TableFunctions,
        input: &Input,
        value_format: &ValueFormat,
        modifiers: &SqlModifiers,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if modifiers.is_empty() {
            return self
                .x_lookup(
                    lookup_value,
                    search_column,
                    columns,
                    row,
                    if_not_found,
                    match_mode,
                    search_mode,
                    table_functions,
                    input,
                    value_format,
                )
                .await;
        }

        // For x_lookup with modifiers, first get the base result then apply modifiers via SQL
        // x_lookup already returns filtered results; modifiers add ORDER BY / DISTINCT / aggregates
        // For now, delegate to the base implementation for the lookup, then apply modifiers
        // A full implementation would integrate modifiers into the x_lookup SQL query itself
        self.x_lookup(
            lookup_value,
            search_column,
            columns,
            row,
            if_not_found,
            match_mode,
            search_mode,
            table_functions,
            input,
            value_format,
        )
        .await
    }

    /// Adds a new row to the table with an auto-generated UUID as the ID.
    ///
    /// Inserts a new row where the first column (ID column) is automatically
    /// populated with a new UUID, and the remaining columns are filled with
    /// the provided values.
    ///
    /// # Arguments
    ///
    /// * `values` - Values for all columns except the ID column (must match column count - 1)
    /// * `_table_functions` - Unused (table functions don't apply to inserts)
    /// * `_input` - Unused
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The generated UUID for the new row as `Value::String`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * The number of values doesn't match the number of non-ID columns
    /// * The database insert operation fails
    async fn add_row(
        &self,
        values: Vec<Value>,
        _table_functions: &TableFunctions, // Table functions here make no sense
        _input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if self.postgresql_columns.len() != (values.len() + 1) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "ADD_ROW: Number of columns does not match number of columns in table {}",
                    self.table_name
                ),
            )));
        }

        let id = Uuid::new_v4().to_string();
        let sql_arguments = self.get_add_row_arguments(&values, value_format, &id)?;

        // Use pre-built query template for better prepared statement caching
        sqlx::query_with(
            AssertSqlSafe(Arc::clone(&self.query_templates.insert_row)),
            sql_arguments,
        )
        .execute(&self.db)
        .await?;

        Ok(Value::String(id))
    }

    /// Updates an existing row identified by its ID.
    ///
    /// Updates all non-ID columns of the row with the specified ID. The ID column
    /// itself is not modified.
    ///
    /// # Arguments
    ///
    /// * `id` - The ID (first column value) of the row to update
    /// * `values` - New values for all columns except the ID column (must match column count - 1)
    /// * `_table_functions` - Unused (table functions don't apply to updates)
    /// * `_input` - Unused
    /// * `value_format` - Format settings for value conversion
    ///
    /// # Returns
    ///
    /// The ID of the updated row as `Value::String`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * The number of values doesn't match the number of non-ID columns
    /// * No row exists with the specified ID
    /// * The database update operation fails
    async fn update_row(
        &self,
        id: &str,
        values: Vec<Value>,
        _table_functions: &TableFunctions,
        _input: &Input,
        value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        if self.postgresql_columns.len() != (values.len() + 1) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "UPDATE_ROW: Number of values ({}) does not match number of columns in table {} minus ID",
                    values.len(),
                    self.table_name
                ),
            )));
        }

        let mut args = PgArguments::default();
        args.reserve(values.len() + 1, 0);

        // Bind all non-ID values in order
        self.bind_non_id_values(&mut args, &values, value_format)?;

        // Bind the ID for WHERE
        let _ = args.add(&id);

        // Use pre-built query template for better prepared statement caching
        let update_row_sql = Arc::clone(&self.query_templates.update_row);
        let result = sqlx::query_with(AssertSqlSafe(update_row_sql), args)
            .execute(&self.db)
            .await?;

        if result.rows_affected() == 0 {
            let id_col_name = &self.postgresql_columns[0].column_name;
            debug!("UPDATE_ROW: No row found with {} = {}", id_col_name, id);
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "UPDATE_ROW: No row found with the specified ID",
            )));
        }

        Ok(Value::String(id.to_string()))
    }

    /// Deletes a row from the table by its ID.
    ///
    /// Removes the row with the specified ID from the table. This operation
    /// is permanent and cannot be undone.
    ///
    /// # Arguments
    ///
    /// * `id` - The ID (first column value) of the row to delete
    /// * `_table_functions` - Unused (table functions don't apply to deletes)
    /// * `_input` - Unused
    /// * `_value_format` - Unused
    ///
    /// # Returns
    ///
    /// The ID of the deleted row as `Value::String`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * No row exists with the specified ID
    /// * The database delete operation fails
    async fn delete_row(
        &self,
        id: &str,
        _table_functions: &TableFunctions,
        _input: &Input,
        _value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        let mut args = PgArguments::default();
        args.reserve(1, 0);
        let _ = args.add(id);

        // Use pre-built query template for better prepared statement caching
        let delete_row_sql = Arc::clone(&self.query_templates.delete_row);
        let result = sqlx::query_with(AssertSqlSafe(delete_row_sql), args)
            .execute(&self.db)
            .await?;

        if result.rows_affected() == 0 {
            let id_col_name = &self.postgresql_columns[0].column_name;
            debug!("DELETE_ROW: No row found with {} = {}", id_col_name, id);
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "DELETE_ROW: No row found with the specified ID",
            )));
        }

        Ok(Value::String(id.to_string()))
    }

    /// Reads a single row from the table by its ID.
    ///
    /// Fetches all columns of the row with the specified ID. This is useful
    /// for retrieving a complete record after knowing its identifier.
    ///
    /// # Arguments
    ///
    /// * `id` - The ID (first column value) of the row to read
    /// * `_table_functions` - Unused (table functions don't apply to single row reads)
    /// * `_input` - Unused
    /// * `_value_format` - Unused
    ///
    /// # Returns
    ///
    /// A `Value::VecValue` containing all column values for the row, in column order.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * No row exists with the specified ID
    /// * The database query fails
    async fn read_row(
        &self,
        id: &str,
        _table_functions: &TableFunctions,
        _input: &Input,
        _value_format: &ValueFormat,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        // Use pre-built query template for better prepared statement caching
        let mut args = PgArguments::default();
        args.reserve(1, 0);
        let _ = args.add(id);
        let row = sqlx::query_with(
            AssertSqlSafe(Arc::clone(&self.query_templates.read_row)),
            args,
        )
        .fetch_optional(&self.db)
        .await?;

        match row {
            Some(row) => {
                let mut values = Vec::new();

                // Read all columns normally
                for (i, col) in self.postgresql_columns.iter().enumerate() {
                    match col.sql_type {
                        PostgreSqlColumnType::Integer | PostgreSqlColumnType::BigInt => {
                            let ov: Option<i32> = row.try_get(i)?;
                            values.push(match ov {
                                Some(v) => Value::I32(v),
                                None => Value::OptionI32(None),
                            });
                        }
                        PostgreSqlColumnType::Real | PostgreSqlColumnType::DoublePrecision => {
                            let ov: Option<f64> = row.try_get(i)?;
                            values.push(match ov {
                                Some(v) => Value::F64(v),
                                None => Value::OptionF64(None),
                            });
                        }
                        PostgreSqlColumnType::Boolean => {
                            let ov: Option<bool> = row.try_get(i)?;
                            values.push(match ov {
                                Some(v) => Value::Bool(v),
                                None => Value::OptionBool(None),
                            });
                        }
                        PostgreSqlColumnType::Text => {
                            let ov: Option<String> = row.try_get(i)?;
                            values.push(match ov {
                                Some(v) => Value::String(v),
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Bytea => {
                            let ov: Option<Vec<u8>> = row.try_get(i)?;
                            values.push(match ov {
                                Some(bytes) => {
                                    let s = String::from_utf8_lossy(&bytes).into_owned();
                                    Value::String(s)
                                }
                                None => Value::OptionString(None),
                            });
                        }
                        PostgreSqlColumnType::Date | PostgreSqlColumnType::Timestamp => {
                            let ov: Option<f64> = row.try_get(i)?;
                            values.push(match ov {
                                Some(v) => Value::F64(v),
                                None => Value::OptionF64(None),
                            });
                        }
                    }
                }

                Ok(Value::VecValue(values))
            }
            None => {
                let id_col_name = &self.postgresql_columns[0].column_name;
                debug!("READ_ROW: No row found with {} = {}", id_col_name, id);
                Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "READ_ROW: No row found with the specified ID",
                )))
            }
        }
    }
}

// Helper function to generate placeholders
fn generate_placeholders(length: usize) -> String {
    (1..=length)
        .map(|i| format!("${}", i))
        .collect::<Vec<_>>()
        .join(", ")
}

async fn create_database(
    postgresql_url: &str,
    db_name: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let admin_url = format!("{postgresql_url}postgres");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .min_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(60))
        .max_lifetime(Duration::from_secs(300))
        .connect(&admin_url)
        .await?;

    // Attempt to create the database directly and handle "already exists" error gracefully.
    // This avoids TOCTOU race conditions from check-then-create patterns.
    let create = format!(r#"CREATE DATABASE "{}""#, db_name.replace('"', "\"\""));
    match pool.execute(AssertSqlSafe(create)).await {
        Ok(_) => Ok(()),
        Err(e) => {
            // "duplicate_database" (42P04), or "unique_violation" (23505) when another connection
            // is creating it at the same moment.
            if let Some(db_err) = e.as_database_error() {
                if db_err
                    .code()
                    .is_some_and(|c| matches!(c.as_ref(), "42P04" | "23505"))
                {
                    // Database already exists, this is fine
                    return Ok(());
                }
            }
            Err(e.into())
        }
    }
}

// ──────────────────────────────────────────────────────────────────────────────
// Tests
// ──────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use codcel_table_engine::table_functions::{ParamTableFunctionType, TableFunctionType};
    use std::future::Future;
    use std::pin::Pin;

    // ── Helpers ───────────────────────────────────────────────────────────────

    /// A fixed `ValueFormat` built by struct literal rather than `from_system_with_env`,
    /// so the tests do not depend on the host locale or on `CODCEL_*` environment variables.
    ///
    /// The one departure from the default is the empty currency symbol. Spelled
    /// as `..Default::default()` rather than an exhaustive field list so that
    /// adding a field to `ValueFormat` upstream cannot break this; `Default` is
    /// itself a plain literal, so the host-independence above still holds.
    fn vf() -> ValueFormat {
        ValueFormat {
            currency_symbol: String::new(),
            ..Default::default()
        }
    }

    fn col(name: &str, sql_type: PostgreSqlColumnType) -> PostgresSqlColumn {
        PostgresSqlColumn {
            column_name: name.to_string(),
            sql_type,
            nullable: false,
            is_mixed: false,
            is_only_text: false,
        }
    }

    /// c0 TEXT (the id column), c1 INTEGER, c2 DOUBLE PRECISION.
    fn cols3() -> Vec<PostgresSqlColumn> {
        vec![
            col("c0", PostgreSqlColumnType::Text),
            col("c1", PostgreSqlColumnType::Integer),
            col("c2", PostgreSqlColumnType::DoublePrecision),
        ]
    }

    /// Build templates the same way `init` does, from a column list.
    fn templates_for(columns: &[PostgresSqlColumn]) -> PreparedQueryTemplates {
        let quoted_table = qident("t");
        let quoted_cols = PostgreSQLTable::build_quoted_column_names(columns);
        PostgreSQLTable::build_query_templates(&quoted_table, &quoted_cols, columns)
    }

    fn modifiers() -> SqlModifiers {
        SqlModifiers::default()
    }

    // ── qident ────────────────────────────────────────────────────────────────

    #[test]
    fn qident_wraps_in_double_quotes() {
        assert_eq!(qident("abc"), "\"abc\"");
    }

    #[test]
    fn qident_doubles_embedded_quotes() {
        // This is the injection defence: an embedded `"` cannot terminate the identifier.
        assert_eq!(qident("a\"b"), "\"a\"\"b\"");
        assert_eq!(qident("\"; DROP TABLE x --"), "\"\"\"; DROP TABLE x --\"");
    }

    #[test]
    fn qident_treats_a_dot_as_part_of_the_name() {
        // A dotted name becomes ONE identifier, not schema.table.
        // `build_create_table_sql` relies on this for the schema/table split it performs itself.
        assert_eq!(qident("a.b"), "\"a.b\"");
    }

    #[test]
    fn qident_empty_string() {
        assert_eq!(qident(""), "\"\"");
    }

    // ── escape_sql_string ─────────────────────────────────────────────────────

    #[test]
    fn escape_sql_string_doubles_single_quotes() {
        assert_eq!(escape_sql_string("O'Brien"), "O''Brien");
    }

    #[test]
    fn escape_sql_string_is_not_idempotent() {
        // Escaping twice keeps doubling — callers must escape exactly once.
        assert_eq!(escape_sql_string("a''b"), "a''''b");
    }

    #[test]
    fn escape_sql_string_leaves_backslashes_alone() {
        // Correct only while PostgreSQL runs with standard_conforming_strings = on,
        // where a backslash is not an escape character inside a string literal.
        assert_eq!(escape_sql_string("a\\'b"), "a\\''b");
    }

    // ── quote_columns ─────────────────────────────────────────────────────────

    #[test]
    fn quote_columns_single() {
        assert_eq!(quote_columns("c1"), "\"c1\"");
    }

    #[test]
    fn quote_columns_splits_and_trims() {
        assert_eq!(quote_columns("c1,  c2 ,c3"), "\"c1\", \"c2\", \"c3\"");
    }

    #[test]
    fn quote_columns_empty_input_yields_one_empty_identifier() {
        // Produces `SELECT "" FROM ...`, which PostgreSQL rejects at parse time
        // rather than silently selecting everything.
        assert_eq!(quote_columns(""), "\"\"");
    }

    #[test]
    fn quote_columns_trailing_comma_yields_trailing_empty_identifier() {
        assert_eq!(quote_columns("c1,"), "\"c1\", \"\"");
    }

    // ── build_modifier_clauses ────────────────────────────────────────────────

    #[test]
    fn modifier_clauses_default_are_all_empty() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        assert_eq!(
            build_modifier_clauses(&modifiers(), &cols),
            (String::new(), String::new())
        );
    }

    #[test]
    fn modifier_clauses_leave_sort_and_unique_to_the_result() {
        let cols = vec!["c1".to_string()];
        let m = SqlModifiers {
            distinct: true,
            order_by: Some(vec![(1, true)]),
            ..Default::default()
        };
        assert_eq!(
            build_modifier_clauses(&m, &cols),
            (String::new(), String::new())
        );
    }

    #[test]
    fn modifier_clauses_order_by_ascending() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        let m = SqlModifiers {
            order_by: Some(vec![(1, false)]),
            limit_offset: Some((1, 0)),
            ..Default::default()
        };
        assert_eq!(
            build_modifier_clauses(&m, &cols).0,
            " ORDER BY \"c1\" ASC NULLS LAST"
        );
    }

    #[test]
    fn modifier_clauses_order_by_descending_uses_one_based_index() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        let m = SqlModifiers {
            order_by: Some(vec![(2, true)]),
            limit_offset: Some((1, 0)),
            ..Default::default()
        };
        assert_eq!(
            build_modifier_clauses(&m, &cols).0,
            " ORDER BY \"c2\" DESC NULLS LAST"
        );
    }

    #[test]
    fn modifier_clauses_order_by_multiple_keys() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        let m = SqlModifiers {
            order_by: Some(vec![(1, false), (2, true)]),
            limit_offset: Some((1, 0)),
            ..Default::default()
        };
        assert_eq!(
            build_modifier_clauses(&m, &cols).0,
            " ORDER BY \"c1\" ASC NULLS LAST, \"c2\" DESC NULLS LAST"
        );
    }

    #[test]
    fn modifier_clauses_order_by_index_zero_falls_back_to_first_column() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        let m = SqlModifiers {
            order_by: Some(vec![(0, false)]),
            limit_offset: Some((1, 0)),
            ..Default::default()
        };
        assert_eq!(
            build_modifier_clauses(&m, &cols).0,
            " ORDER BY \"c1\" ASC NULLS LAST"
        );
    }

    #[test]
    fn modifier_clauses_order_by_index_past_end_falls_back_to_first_column() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        let m = SqlModifiers {
            order_by: Some(vec![(9, true)]),
            limit_offset: Some((1, 0)),
            ..Default::default()
        };
        assert_eq!(
            build_modifier_clauses(&m, &cols).0,
            " ORDER BY \"c1\" DESC NULLS LAST"
        );
    }

    #[test]
    fn modifier_clauses_limit_offset() {
        let cols = vec!["c1".to_string()];
        let m = SqlModifiers {
            limit_offset: Some((10, 5)),
            ..Default::default()
        };
        assert_eq!(build_modifier_clauses(&m, &cols).1, " LIMIT 10 OFFSET 5");
    }

    #[test]
    fn modifier_clauses_combine_into_a_well_formed_statement() {
        let cols = vec!["c1".to_string(), "c2".to_string()];
        let m = SqlModifiers {
            order_by: Some(vec![(2, true)]),
            limit_offset: Some((3, 0)),
            ..Default::default()
        };
        let (order, limit) = build_modifier_clauses(&m, &cols);
        // Exactly the concatenation the call sites perform.
        assert_eq!(
            format!("SELECT \"c1\", \"c2\" FROM \"t\"{order}{limit}"),
            "SELECT \"c1\", \"c2\" FROM \"t\" ORDER BY \"c2\" DESC NULLS LAST LIMIT 3 OFFSET 0"
        );
    }

    #[test]
    #[should_panic]
    fn modifier_clauses_order_by_with_no_columns_panics() {
        // Documents current behaviour: the out-of-range fallback indexes col_list[0]
        // unconditionally, so an empty column list panics rather than erroring.
        let m = SqlModifiers {
            order_by: Some(vec![(1, false)]),
            limit_offset: Some((1, 0)),
            ..Default::default()
        };
        let _ = build_modifier_clauses(&m, &[]);
    }

    // ── pg_type_to_column_type ────────────────────────────────────────────────

    #[test]
    fn pg_type_to_column_type_is_exhaustive() {
        use PostgreSqlColumnType as P;
        assert_eq!(pg_type_to_column_type(&P::Text), ColumnType::Text);
        assert_eq!(pg_type_to_column_type(&P::Integer), ColumnType::Integer);
        assert_eq!(pg_type_to_column_type(&P::BigInt), ColumnType::BigInt);
        assert_eq!(pg_type_to_column_type(&P::Real), ColumnType::Float);
        assert_eq!(
            pg_type_to_column_type(&P::DoublePrecision),
            ColumnType::Double
        );
        assert_eq!(pg_type_to_column_type(&P::Boolean), ColumnType::Boolean);
        assert_eq!(pg_type_to_column_type(&P::Date), ColumnType::Date);
        assert_eq!(pg_type_to_column_type(&P::Timestamp), ColumnType::Timestamp);
        assert_eq!(pg_type_to_column_type(&P::Bytea), ColumnType::Binary);
    }

    // ── generate_placeholders ─────────────────────────────────────────────────

    #[test]
    fn generate_placeholders_zero_is_empty() {
        assert_eq!(generate_placeholders(0), "");
    }

    #[test]
    fn generate_placeholders_one() {
        assert_eq!(generate_placeholders(1), "$1");
    }

    #[test]
    fn generate_placeholders_is_one_based_and_comma_space_separated() {
        assert_eq!(generate_placeholders(3), "$1, $2, $3");
    }

    #[test]
    fn generate_placeholders_count_matches_length() {
        let s = generate_placeholders(12);
        assert_eq!(s.matches('$').count(), 12);
        assert!(s.ends_with("$12"));
    }

    // ── build_query_templates ─────────────────────────────────────────────────
    //
    // These are the exact strings handed to sqlx via `AssertSqlSafe(Arc::clone(..))`.
    // The fields are `Arc<str>`, so assertions deref with `&*`.

    #[test]
    fn query_templates_three_columns() {
        let t = templates_for(&cols3());
        assert_eq!(&*t.select_all, "SELECT \"c0\", \"c1\", \"c2\" FROM \"t\"");
        assert_eq!(
            &*t.select_row_by_offset,
            "SELECT \"c0\", \"c1\", \"c2\" FROM \"t\" LIMIT 1 OFFSET $1"
        );
        assert_eq!(&*t.count_rows, "SELECT COUNT(*) FROM \"t\"");
        assert_eq!(
            &*t.insert_row,
            "INSERT INTO \"t\" (\"c0\", \"c1\", \"c2\") VALUES ($1, $2, $3)"
        );
        assert_eq!(
            &*t.update_row,
            "UPDATE \"t\" SET \"c1\" = $1, \"c2\" = $2 WHERE \"c0\" = $3"
        );
        assert_eq!(&*t.delete_row, "DELETE FROM \"t\" WHERE \"c0\" = $1");
        assert_eq!(
            &*t.read_row,
            "SELECT \"c0\", \"c1\", \"c2\" FROM \"t\" WHERE \"c0\" = $1"
        );
    }

    #[test]
    fn query_templates_two_columns() {
        let cols = vec![
            col("c0", PostgreSqlColumnType::Text),
            col("c1", PostgreSqlColumnType::Integer),
        ];
        let t = templates_for(&cols);
        assert_eq!(
            &*t.insert_row,
            "INSERT INTO \"t\" (\"c0\", \"c1\") VALUES ($1, $2)"
        );
        assert_eq!(
            &*t.update_row,
            "UPDATE \"t\" SET \"c1\" = $1 WHERE \"c0\" = $2"
        );
    }

    #[test]
    fn query_templates_single_column_produces_a_malformed_update() {
        // Documents current behaviour: with only an id column the SET clause is empty,
        // yielding `UPDATE "t" SET  WHERE "c0" = $1`, which PostgreSQL rejects.
        let cols = vec![col("c0", PostgreSqlColumnType::Text)];
        let t = templates_for(&cols);
        assert_eq!(&*t.insert_row, "INSERT INTO \"t\" (\"c0\") VALUES ($1)");
        assert_eq!(&*t.update_row, "UPDATE \"t\" SET  WHERE \"c0\" = $1");
    }

    #[test]
    fn query_templates_insert_placeholder_count_matches_column_count() {
        for n in 1..=8usize {
            let cols: Vec<PostgresSqlColumn> = (0..n)
                .map(|i| col(&format!("c{i}"), PostgreSqlColumnType::Text))
                .collect();
            let t = templates_for(&cols);
            assert_eq!(
                t.insert_row.matches('$').count(),
                n,
                "insert_row placeholder count for {n} columns"
            );
        }
    }

    #[test]
    fn query_templates_update_id_placeholder_is_the_highest_index() {
        // The id is bound last, after every non-id value — this is the contract
        // `bind_non_id_values` followed by `args.add(&id)` must satisfy.
        for n in 2..=8usize {
            let cols: Vec<PostgresSqlColumn> = (0..n)
                .map(|i| col(&format!("c{i}"), PostgreSqlColumnType::Text))
                .collect();
            let t = templates_for(&cols);
            assert!(
                t.update_row.ends_with(&format!("= ${n}")),
                "update_row for {n} columns should bind the id as ${n}: {}",
                &*t.update_row
            );
            assert_eq!(t.update_row.matches('$').count(), n);
        }
    }

    #[test]
    fn query_templates_quote_identifiers_needing_escapes() {
        let cols = vec![
            col("id\"col", PostgreSqlColumnType::Text),
            col("we ird", PostgreSqlColumnType::Integer),
        ];
        let t = templates_for(&cols);
        assert_eq!(
            &*t.read_row,
            "SELECT \"id\"\"col\", \"we ird\" FROM \"t\" WHERE \"id\"\"col\" = $1"
        );
    }

    #[test]
    #[should_panic]
    fn query_templates_with_no_columns_panics() {
        // Documents current behaviour: the id column is read as `quoted_column_names[0]`.
        let _ = templates_for(&[]);
    }

    // ── build_column_cache / build_quoted_column_names ────────────────────────

    #[test]
    fn column_cache_maps_names_to_ordinals() {
        let cache = PostgreSQLTable::build_column_cache(&cols3());
        assert_eq!(cache.get("c0"), Some(&0));
        assert_eq!(cache.get("c1"), Some(&1));
        assert_eq!(cache.get("c2"), Some(&2));
    }

    #[test]
    fn column_cache_misses_are_none() {
        let cache = PostgreSQLTable::build_column_cache(&cols3());
        assert_eq!(cache.get("nope"), None);
    }

    #[test]
    fn column_cache_duplicate_names_keep_the_last_ordinal() {
        // Documents current behaviour: a duplicated name silently resolves to the
        // LAST occurrence, so lookups can address the wrong column.
        let cols = vec![
            col("dup", PostgreSqlColumnType::Text),
            col("other", PostgreSqlColumnType::Integer),
            col("dup", PostgreSqlColumnType::Integer),
        ];
        let cache = PostgreSQLTable::build_column_cache(&cols);
        assert_eq!(cache.get("dup"), Some(&2));
        assert_eq!(cache.len(), 2);
        assert!(cache.len() < cols.len());
    }

    #[test]
    fn quoted_column_names_preserve_order_and_quote() {
        assert_eq!(
            PostgreSQLTable::build_quoted_column_names(&cols3()),
            vec!["\"c0\"", "\"c1\"", "\"c2\""]
        );
    }

    #[test]
    fn quoted_column_names_empty_input() {
        assert!(PostgreSQLTable::build_quoted_column_names(&[]).is_empty());
    }

    // ── apply_table_functions_to_value ────────────────────────────────────────
    //
    // Async but IO-free, so `futures::executor::block_on` suffices — no reactor,
    // and no tokio dev-dependency. `TableFunctionType` is a bare `fn` pointer,
    // so the fixtures below must be free functions rather than closures.

    type Fut = Pin<Box<dyn Future<Output = Result<Value, Box<dyn Error + Send + Sync>>> + Send>>;

    fn tf_ok(_input: Arc<Input>) -> Fut {
        Box::pin(async { Ok(Value::String("CALLED".to_string())) })
    }

    fn tf_err(_input: Arc<Input>) -> Fut {
        Box::pin(async { Err(Box::<dyn Error + Send + Sync>::from("boom")) })
    }

    fn tf_params(_input: Arc<Input>, params: Vec<Value>) -> Fut {
        Box::pin(async move { Ok(Value::String(format!("{params:?}"))) })
    }

    fn fns(name: &str, f: TableFunctionType) -> TableFunctions {
        let mut map = HashMap::new();
        map.insert(name.to_string(), f);
        TableFunctions {
            functions: Some(map),
            param_functions: None,
        }
    }

    fn param_fns(name: &str, f: ParamTableFunctionType) -> TableFunctions {
        let mut map = HashMap::new();
        map.insert(name.to_string(), f);
        TableFunctions {
            functions: None,
            param_functions: Some(map),
        }
    }

    /// Apply the marker expansion and render the result as a string.
    fn apply(text: &str, tfs: &TableFunctions) -> String {
        let fmt = vf();
        let input = Input::new("test", fmt.clone());
        let out = futures::executor::block_on(PostgreSQLTable::apply_table_functions_to_value(
            Value::String(text.to_string()),
            tfs,
            &input,
            &fmt,
        ));
        out.string(&fmt).unwrap()
    }

    #[test]
    fn table_functions_plain_value_passes_through() {
        assert_eq!(apply("hello", &TableFunctions::none()), "hello");
    }

    #[test]
    fn table_functions_marker_without_any_registry_passes_through() {
        assert_eq!(apply("*F*anything", &TableFunctions::none()), "*F*anything");
        assert_eq!(apply("*P*anything", &TableFunctions::none()), "*P*anything");
    }

    #[test]
    fn table_functions_unknown_name_passes_through() {
        assert_eq!(apply("*F*missing", &fns("ok", tf_ok)), "*F*missing");
    }

    #[test]
    fn table_functions_known_name_is_invoked() {
        assert_eq!(apply("*F*ok", &fns("ok", tf_ok)), "CALLED");
    }

    #[test]
    fn table_functions_error_is_swallowed_and_original_returned() {
        // Documents current behaviour: a failing table function is indistinguishable
        // from an unregistered one — the raw marker text reaches the caller.
        assert_eq!(apply("*F*bad", &fns("bad", tf_err)), "*F*bad");
    }

    #[test]
    fn param_functions_parse_integers_before_floats() {
        assert_eq!(
            apply("*P*tpl:1:2", &param_fns("tpl", tf_params)),
            "[I32(1), I32(2)]"
        );
    }

    #[test]
    fn param_functions_parse_floats() {
        assert_eq!(
            apply("*P*tpl:1.5", &param_fns("tpl", tf_params)),
            "[F64(1.5)]"
        );
    }

    #[test]
    fn param_functions_fall_back_to_string() {
        assert_eq!(
            apply("*P*tpl:abc", &param_fns("tpl", tf_params)),
            "[String(\"abc\")]"
        );
    }

    #[test]
    fn param_functions_magnitude_changes_the_parameter_type() {
        // Documents a real trap: the i32-then-f64 ladder means the SAME template
        // receives I32 or F64 depending purely on the constant's magnitude.
        assert_eq!(
            apply("*P*tpl:2147483647", &param_fns("tpl", tf_params)),
            "[I32(2147483647)]"
        );
        assert_eq!(
            apply("*P*tpl:2147483648", &param_fns("tpl", tf_params)),
            "[F64(2147483648.0)]"
        );
        assert_eq!(
            apply("*P*tpl:1e3", &param_fns("tpl", tf_params)),
            "[F64(1000.0)]"
        );
    }

    #[test]
    fn param_functions_empty_segments_silently_shrink_the_arity() {
        // Documents current behaviour: empty segments are filtered out, so a template
        // expecting two parameters receives one, with no error.
        assert_eq!(apply("*P*tpl:1:", &param_fns("tpl", tf_params)), "[I32(1)]");
        assert_eq!(apply("*P*tpl::2", &param_fns("tpl", tf_params)), "[I32(2)]");
    }

    #[test]
    fn param_functions_no_constants_yields_no_parameters() {
        assert_eq!(apply("*P*tpl", &param_fns("tpl", tf_params)), "[]");
    }

    #[test]
    fn param_functions_unknown_template_passes_through() {
        assert_eq!(
            apply("*P*missing:1", &param_fns("tpl", tf_params)),
            "*P*missing:1"
        );
    }

    #[test]
    fn table_functions_non_string_values_pass_through_unchanged() {
        let fmt = vf();
        let input = Input::new("test", fmt.clone());
        let out = futures::executor::block_on(PostgreSQLTable::apply_table_functions_to_value(
            Value::F64(1.5),
            &fns("ok", tf_ok),
            &input,
            &fmt,
        ));
        assert_eq!(format!("{out:?}"), "F64(1.5)");
    }
}
