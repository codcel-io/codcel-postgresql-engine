// SPDX-FileCopyrightText: Copyright (c) 2026 Codcel
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// This file is part of Codcel (https://codcel.io).
// See LICENSE-MIT and LICENSE-APACHE in the project root.

#![allow(
    clippy::unwrap_used,
    reason = "clippy's allow-*-in-tests keys do not reach helper functions of a test target"
)]

//! XLOOKUP, XMATCH and the totals of a FILTER on a table in PostgreSQL. Needs a server that may be written to:
//! `CODCEL_POSTGRESQL_URL=postgresql://postgres@localhost:5432/ cargo test --test postgresql -- --ignored`.
//! It makes a database of its own, `codcel_engine_test`, and a new table in each run.

use codcel_calculation_engine::condition_base::{
    average_ifs, count_ifs, max_ifs, min_ifs, sum_ifs,
};
use codcel_calculation_engine::excel_error::{err_to_box, ExcelError};
use codcel_calculation_engine::input::Input;
use codcel_calculation_engine::value::Value;
use codcel_calculation_engine::value_format::ValueFormat;
use codcel_postgresql_engine::PostgreSQLTable;
use codcel_table_engine::codcel_table::CodcelTable;
use codcel_table_engine::condition::{Condition, ConditionValue};
use codcel_table_engine::sql_modifiers::{SqlAggregate, SqlModifiers};
use codcel_table_engine::table_constants::BLANK_LOOKUP_VALUE;
use codcel_table_engine::table_functions::TableFunctions;
use datafusion::arrow::array::{ArrayRef, BooleanArray, Float64Array, Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use sqlx::{AssertSqlSafe, Connection, PgConnection, Row};
use std::collections::HashMap;
use std::error::Error;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

/// | name  | age | height  | member | note    |
/// |-------|-----|---------|--------|---------|
/// | Bob   | 22  | 1.7     | TRUE   | a       |
/// | Fred  | 39  | 1.6     | FALSE  | *blank* |
/// | Anna  | 50  | *blank* | TRUE   | 50%     |
/// | bob   | 39  | 1.8     | FALSE  | it's    |
async fn table(name: &str) -> PostgreSQLTable {
    let schema = Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("age", DataType::Int32, false),
        Field::new("height", DataType::Float64, true),
        Field::new("member", DataType::Boolean, false),
        Field::new("note", DataType::Utf8, true),
    ]);
    let heights = vec![Some(1.7), Some(1.6), None, Some(1.8)];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["Bob", "Fred", "Anna", "bob"])),
        Arc::new(Int32Array::from(vec![22, 39, 50, 39])),
        Arc::new(Float64Array::from(heights)),
        Arc::new(BooleanArray::from(vec![true, false, true, false])),
        Arc::new(StringArray::from(vec!["a", "", "50%", "it's"])),
    ];
    load(name, schema, columns).await
}

/// The table `Data` of codcel-tests/crud-rows, and two rows of its table `Stock`.
///
/// | name | q_1 | q_2     | q_3 | q_4 | note    |
/// |------|-----|---------|-----|-----|---------|
/// | Bob  | 10  | 20      | 30  | 40  | x       |
/// | Ann  | 40  | 10      | 60  | 20  | *blank* |
/// | Cy   | 20  | 30      | 20  | 30  | *blank* |
/// | Bee  | 5   | *blank* | 20  | 20  | n/a     |
async fn quarters(name: &str) -> PostgreSQLTable {
    let schema = Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("q_1", DataType::Int32, false),
        Field::new("q_2", DataType::Int32, true),
        Field::new("q_3", DataType::Int32, false),
        Field::new("q_4", DataType::Int32, false),
        Field::new("note", DataType::Utf8, true),
    ]);
    let second = vec![Some(20), Some(10), Some(30), None];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["Bob", "Ann", "Cy", "Bee"])),
        Arc::new(Int32Array::from(vec![10, 40, 20, 5])),
        Arc::new(Int32Array::from(second)),
        Arc::new(Int32Array::from(vec![30, 60, 20, 20])),
        Arc::new(Int32Array::from(vec![40, 20, 30, 20])),
        Arc::new(StringArray::from(vec!["x", "", "", "n/a"])),
    ];
    load(name, schema, columns).await
}

/// A new table in PostgreSQL. Its columns that may be blank are the optional ones.
async fn load(name: &str, schema: Schema, columns: Vec<ArrayRef>) -> PostgreSQLTable {
    let optional = schema.fields().iter().filter(|field| field.is_nullable());
    let optional = optional.map(|field| field.name().clone()).collect();
    write_file(name, schema, columns);
    open(name, optional).await.unwrap()
}

/// The table's name in the database: a new one in each run.
fn table_name(name: &str) -> String {
    format!("{name}_{}", std::process::id())
}

/// Writes the rows to a Parquet file, in groups that can be read at the same time.
fn write_file(name: &str, schema: Schema, columns: Vec<ArrayRef>) {
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    let path = directory.join(format!("{}_xyz0.parquet", table_name(name)));
    let groups = WriterProperties::builder().set_max_row_group_row_count(Some(20_000));
    let file = File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, Some(groups.build())).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// The table of a file written before, which is loaded if the database does not have it.
async fn open(
    name: &str,
    optional: Vec<String>,
) -> Result<PostgreSQLTable, Box<dyn Error + Send + Sync>> {
    let file = format!("{}.parquet", table_name(name));
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    let path = directory.join(&file).to_string_lossy().into_owned();
    PostgreSQLTable::init(
        path.clone(),
        &file,
        "codcel_engine_test",
        vec![],
        path,
        &file,
        true,
        vec![],
        optional,
    )
    .await
}

/// Runs a statement in the tests' database, and gives the first value of its first row.
async fn sql(statement: String) -> Option<i64> {
    let url = std::env::var("CODCEL_POSTGRESQL_URL").unwrap();
    let mut connection = PgConnection::connect(&format!("{url}codcel_engine_test"))
        .await
        .unwrap();
    let row = sqlx::query(AssertSqlSafe(statement))
        .fetch_optional(&mut connection)
        .await
        .unwrap();
    row.map(|row| row.get(0))
}

/// Rows `r1`, `r2`, ... with a town and the row's number as its amount.
async fn towns(name: &str, towns: Vec<String>) -> PostgreSQLTable {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("town", DataType::Utf8, false),
        Field::new("amount", DataType::Int32, false),
    ]);
    let rows = 1..=i32::try_from(towns.len()).unwrap();
    let ids: Vec<String> = rows.clone().map(|row| format!("r{row}")).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(ids)),
        Arc::new(StringArray::from(towns)),
        Arc::new(Int32Array::from_iter_values(rows)),
    ];
    load(name, schema, columns).await
}

/// What each lookup finds for a town: MATCH, XMATCH from the last row, and the amount from an exact
/// VLOOKUP, an XLOOKUP and an XLOOKUP from the last row. 0 for nothing.
async fn found(table: &PostgreSQLTable, town: &str) -> [i32; 5] {
    let format = ValueFormat::from_language("en-US");
    let input = Input::new("test", format.clone());
    let none = TableFunctions::none();
    let x_lookup = |search| {
        table.x_lookup(
            town, "town", "amount", 0, None, None, search, &none, &input, &format,
        )
    };
    let results = [
        table.match_table(town, Some(0), "town", 0, &format).await,
        table
            .x_match(town, Some(0), Some(-1), "town", 0, &format)
            .await,
        table
            .v_lookup(town, "amount", "town", Some(false), &none, &input, &format)
            .await,
        x_lookup(None).await,
        x_lookup(Some(-1)).await,
    ];
    results.map(|result| match result {
        Ok(Value::I32(number)) => number,
        Ok(other) => panic!("{other:?}"),
        Err(_) => 0,
    })
}

fn column_of(cells: Vec<Value>) -> Value {
    Value::AreaValue(cells.into_iter().map(|cell| vec![cell]).collect())
}

/// The amounts of INDEX for each row, and those of the whole column.
async fn amounts(table: &PostgreSQLTable, rows: i32) -> (Vec<Value>, Value) {
    let format = ValueFormat::from_language("en-US");
    let input = Input::new("test", format.clone());
    let none = TableFunctions::none();
    let mut cells = vec![];
    for row in 1..=rows {
        let cell = table.index(row, Some(3), &none, &input, &format).await;
        cells.push(cell.unwrap());
    }
    let column = table.index(0, Some(3), &none, &input, &format).await;
    (cells, column.unwrap())
}

/// PostgreSQL returns an updated row after the others, and a new one in the place of a deleted one.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn rows_keep_their_positions() {
    let names = ["York", "Bath", "York", "Ely", "Bath"];
    let table = towns("positions", names.map(String::from).to_vec()).await;
    let format = ValueFormat::from_language("en-US");
    let input = Input::new("test", format.clone());
    let none = TableFunctions::none();
    let row = |town: &str, amount| vec![Value::String(town.to_string()), Value::I32(amount)];
    assert_eq!(found(&table, "York").await, [1, 3, 1, 1, 3]);
    assert_eq!(found(&table, "yORK").await, [1, 3, 1, 1, 3]);

    table
        .update_row("r1", row("York", 10), &none, &input, &format)
        .await
        .unwrap();
    assert_eq!(found(&table, "York").await, [1, 3, 10, 10, 3]);
    assert_eq!(found(&table, "Bath").await, [2, 5, 2, 2, 5]);

    table
        .delete_row("r2", &none, &input, &format)
        .await
        .unwrap();
    sql(format!("VACUUM \"{}\"", table_name("positions"))).await;
    table
        .add_row(row("Ely", 60), &none, &input, &format)
        .await
        .unwrap();
    assert_eq!(found(&table, "York").await, [1, 2, 10, 10, 3]);
    assert_eq!(found(&table, "Bath").await, [4, 4, 5, 5, 5]);
    assert_eq!(found(&table, "Ely").await, [3, 5, 4, 4, 60]);
    let expected = [10, 3, 4, 5, 60].map(Value::I32).to_vec();
    assert_eq!(
        amounts(&table, 5).await,
        (expected.clone(), column_of(expected))
    );
    let all = table.select_all("town, amount", &none, &input, &format);
    let expected = [
        ("York", 10),
        ("York", 3),
        ("Ely", 4),
        ("Bath", 5),
        ("Ely", 60),
    ];
    let expected = expected.map(|(town, amount)| row(town, amount)).to_vec();
    assert_eq!(all.await.unwrap(), Value::AreaValue(expected));
}

/// A large file is read in parts, and a large table from anywhere, unless they are told not to.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn a_large_table_keeps_the_order_of_its_file() {
    let mut names: Vec<String> = (0..300_000_u64)
        .map(|row| {
            format!(
                "{:064x}",
                u128::from(row).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c)
            )
        })
        .collect();
    names[150_000] = "York".to_string();
    names[290_000] = "York".to_string();
    names[200_000] = "Ely".to_string();
    let table = towns("large", names).await;
    for _ in 0..3 {
        let york = [150_001, 290_001, 150_001, 150_001, 290_001];
        assert_eq!(found(&table, "York").await, york);
        assert_eq!(found(&table, "Ely").await, [200_001; 5]);
    }
}

/// PostgreSQL takes no more than 65,535 values in one statement.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn a_table_can_have_many_columns_and_rows() {
    let mut fields = vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("town", DataType::Utf8, false),
    ];
    let texts = |prefix: &str| (1..=3_000).map(|row| format!("{prefix}{row}")).collect();
    let texts = |prefix: &str| -> ArrayRef {
        let texts: Vec<String> = texts(prefix);
        Arc::new(StringArray::from(texts))
    };
    let mut columns = vec![texts("r"), texts("t")];
    for column in 1..=38 {
        fields.push(Field::new(format!("c_{column}"), DataType::Utf8, false));
        columns.push(texts("x"));
    }
    fields.push(Field::new("amount", DataType::Int32, false));
    columns.push(Arc::new(Int32Array::from_iter_values(1..=3_000)));
    let table = load("wide", Schema::new(fields), columns).await;
    assert_eq!(found(&table, "t3000").await, [3_000; 5]);
}

/// A table without its rows would count as loaded the next time.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn a_load_that_fails_leaves_no_table() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("town", DataType::Utf8, false),
        Field::new("amount", DataType::Int32, true),
    ]);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["r1", "r2"])),
        Arc::new(StringArray::from(vec!["Bath", "York"])),
        Arc::new(Int32Array::from(vec![None, Some(2)])),
    ];
    write_file("fails", schema, columns);
    // The blank cell is in a column that has to have a value.
    assert!(open("fails", vec![]).await.is_err());
    let table = open("fails", vec!["amount".to_string()]).await.unwrap();
    assert_eq!(found(&table, "York").await, [2; 5]);
}

/// Several servers can start at the same time, on a database without the table.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn a_table_is_loaded_once() {
    drop(towns("once", vec!["York".to_string(); 5_000]).await);
    sql(format!("DROP TABLE \"{}\"", table_name("once"))).await;
    let tables = futures::future::join_all((0..4).map(|_| open("once", vec![]))).await;
    assert!(tables.iter().all(Result::is_ok));
    let rows = sql(format!("SELECT COUNT(*) FROM \"{}\"", table_name("once"))).await;
    assert_eq!(rows, Some(5_000));
}

/// A table made by an earlier version has no row numbers, and is used as it is.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn a_table_without_row_numbers_still_works() {
    let names = ["York", "Bath", "York", "Ely"];
    drop(towns("earlier", names.map(String::from).to_vec()).await);
    let table = table_name("earlier");
    sql(format!(
        "ALTER TABLE \"{table}\" DROP COLUMN codcel_row_number"
    ))
    .await;
    let table = open("earlier", vec![]).await.unwrap();
    assert_eq!(found(&table, "Bath").await, [2; 5]);
    assert_eq!(found(&table, "Ely").await, [4; 5]);
    let expected = [1, 2, 3, 4].map(Value::I32).to_vec();
    assert_eq!(
        amounts(&table, 4).await,
        (expected.clone(), column_of(expected))
    );
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn x_lookup_and_x_match_find_what_excel_finds() {
    let table = table("people").await;
    let format = ValueFormat::from_language("en-US");
    let input = Input::new("test", format.clone());
    let functions = TableFunctions::none();
    // value, column searched, match mode, search mode, position in the table
    let cases = [
        ("fred", "name", 0, 1, Some(2)),
        ("BOB", "name", 0, 1, Some(1)),
        ("BOB", "name", 0, -1, Some(4)),
        ("39", "age", 0, 1, Some(2)),
        ("39", "age", 0, -1, Some(4)),
        ("40", "age", -1, 1, Some(2)),
        ("40", "age", -1, -1, Some(4)),
        ("23", "age", 1, 1, Some(2)),
        ("23", "age", 1, -1, Some(4)),
        ("51", "age", 1, 1, None),
        ("21", "age", -1, 1, None),
        ("1.6", "height", 0, 1, Some(2)),
        ("1.65", "height", 1, 1, Some(1)),
        ("TRUE", "member", 0, -1, Some(3)),
        ("fr*", "name", 2, 1, Some(2)),
        ("?ob", "name", 2, -1, Some(4)),
        ("39", "age", 2, 1, Some(2)),
        ("*%", "note", 2, 1, Some(3)),
        ("it's", "note", 0, 1, Some(4)),
        (BLANK_LOOKUP_VALUE, "note", 0, 1, Some(2)),
        (BLANK_LOOKUP_VALUE, "height", 0, 1, Some(3)),
        (BLANK_LOOKUP_VALUE, "name", 0, 1, None),
        ("Zoe", "name", 0, 1, None),
        // A text is in no column of numbers, and is no SQL either.
        ("Fred", "age", 0, 1, None),
        ("0 OR 1=1", "age", 0, 1, None),
        ("x' OR 'a'='a", "name", 0, 1, None),
    ];
    let names = ["Bob", "Fred", "Anna", "bob"];
    for (value, column, match_mode, search_mode, position) in cases {
        let case = format!("{value:?} in {column}, {match_mode}, {search_mode}");
        let (modes, search) = (Some(match_mode), Some(search_mode));
        let found = table
            .x_match(value, modes, search, column, 0, &format)
            .await;
        assert_eq!(found.ok(), position.map(Value::I32), "XMATCH {case}");
        let found = table
            .x_lookup(
                value,
                column,
                "name",
                0,
                Some("none".to_string()),
                modes,
                search,
                &functions,
                &input,
                &format,
            )
            .await
            .unwrap();
        let name = position.map_or("none", |position| names[position as usize - 1]);
        assert_eq!(found, Value::String(name.to_string()), "XLOOKUP {case}");
    }

    let row = table
        .x_lookup(
            "Fred",
            "name",
            "member,age,name",
            0,
            None,
            None,
            None,
            &functions,
            &input,
            &format,
        )
        .await
        .unwrap();
    let expected = vec![
        Value::Bool(false),
        Value::I32(39),
        Value::String("Fred".to_string()),
    ];
    assert_eq!(row, Value::VecValue(expected));
}

/// Excel's results: codcel-tests/crud-rows/saved.tsv.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn lookups_along_a_row_find_what_excel_finds() {
    let table = quarters("quarters").await;
    let format = ValueFormat::from_language("en-US");
    let quarters = "q_1,q_2,q_3,q_4";
    let named = "name,q_1,q_2,q_3,q_4";
    let stock = "q_1,q_2,note,q_4";
    // value, columns, row, match mode, search mode, position
    let cases = [
        ("25", quarters, 1, 0, 1, None),
        ("25", quarters, 1, -1, 1, Some(2)),
        ("25", quarters, 1, 1, 1, Some(3)),
        ("25", quarters, 2, -1, 1, Some(4)),
        ("25", quarters, 2, 1, 1, Some(1)),
        ("25", quarters, 3, -1, 1, Some(1)),
        ("25", quarters, 3, 1, 1, Some(2)),
        ("25", quarters, 3, -1, -1, Some(3)),
        ("25", quarters, 3, 1, -1, Some(4)),
        ("30", quarters, 3, 0, -1, Some(4)),
        ("1", quarters, 2, -1, 1, None),
        ("99", quarters, 2, 1, 1, None),
        ("an*", named, 2, 2, 1, Some(1)),
        ("a", named, 2, 1, 1, Some(1)),
        ("99", named, 2, 1, 1, Some(1)),
        ("12", stock, 4, -1, 1, Some(1)),
        ("12", stock, 4, 1, 1, Some(4)),
        ("b", stock, 4, 1, 1, Some(3)),
        (BLANK_LOOKUP_VALUE, stock, 4, 0, 1, Some(2)),
        (BLANK_LOOKUP_VALUE, stock, 1, 0, 1, None),
        ("0", stock, 4, 0, 1, None),
        // No such row.
        ("10", quarters, 9, 0, 1, None),
    ];
    for (value, columns, row, match_mode, search_mode, position) in cases {
        let (modes, search) = (Some(match_mode), Some(search_mode));
        let found = table
            .x_match(value, modes, search, columns, row, &format)
            .await;
        let case = format!("{value:?} in {columns} of row {row}, {match_mode}, {search_mode}");
        assert_eq!(found.ok(), position.map(Value::I32), "{case}");
    }

    // INDEX of all rows and columns, and of a row.
    let input = Input::new("test", format.clone());
    let functions = TableFunctions::none();
    let all = table.index(0, Some(0), &functions, &input, &format).await;
    let rows = all.unwrap().into_area_of_value().unwrap();
    let numbers: Vec<&[Value]> = rows.iter().map(|row| &row[1..5]).collect();
    let ann = [40, 10, 60, 20].map(Value::I32);
    assert_eq!((numbers.len(), numbers[1]), (4, ann.as_slice()));
    let row = table.index(2, Some(0), &functions, &input, &format).await;
    assert_eq!(row.unwrap().into_vec_value().unwrap()[1..5], ann);

    // The column found, without the row searched.
    let found = table
        .x_lookup(
            "25",
            quarters,
            "q_2,q_3,q_4,name",
            2,
            None,
            Some(-1),
            None,
            &functions,
            &input,
            &format,
        )
        .await
        .unwrap();
    let names = ["Bob", "Cy", "Bee"].map(|name| Value::String(name.to_string()));
    assert_eq!(found, Value::VecValue(names.to_vec()));
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn totals_of_a_filter_are_excel_s() {
    use SqlAggregate::*;
    let table = table("totals").await;
    let format = ValueFormat::from_language("en-US");
    let input = Input::new("test", format.clone());
    let functions = TableFunctions::none();
    // columns, aggregate, FILTER(columns, age > 22), all rows
    let cases = [
        ("age", Max, 50.0, 50.0),
        ("age", Min, 39.0, 22.0),
        ("age", Sum, 128.0, 150.0),
        ("age", Average, 128.0 / 3.0, 37.5),
        ("age", CountNumbers, 3.0, 4.0),
        ("age", CountA, 3.0, 4.0),
        ("age", Count, 3.0, 4.0),
        ("age", StdevS, 6.350852961085883, 11.561430130683084),
        ("age", VarP, 242.0 / 9.0, 100.25),
        ("height", Max, 1.8, 1.8),
        ("height", Average, 1.7, 1.7),
        ("height", AverageOfRows, 3.4 / 3.0, 5.1 / 4.0),
        ("height", CountNumbers, 2.0, 3.0),
        ("name", CountNumbers, 0.0, 0.0),
        ("member", CountNumbers, 0.0, 0.0),
        ("name,age,height,member", Average, 131.4 / 5.0, 155.1 / 7.0),
        ("name,age,height,member", CountNumbers, 5.0, 7.0),
        ("name,age,height,member", CountA, 12.0, 15.0),
        ("name,age,height,member", Min, 1.6, 1.6),
    ];
    for (columns, aggregate, filtered, all) in cases {
        let case = format!("{aggregate:?} of {columns}");
        let modifiers = SqlModifiers {
            aggregate: Some(aggregate),
            ..Default::default()
        };
        let condition = Condition::new(
            ConditionValue::new_columns("age", false),
            ">",
            ConditionValue::new_value(Value::I32(22), false),
        );
        let found = table
            .filter_with_modifiers(
                condition, "", columns, &functions, &input, &format, &modifiers,
            )
            .await
            .unwrap();
        assert_near(&found, filtered, &case);
        let found = table
            .select_all_with_modifiers(columns, &functions, &input, &format, &modifiers)
            .await
            .unwrap();
        assert_near(&found, all, &case);
    }
}

fn assert_near(found: &Value, expected: f64, case: &str) {
    let near = matches!(found, Value::F64(found) if (found - expected).abs() < 1e-9);
    assert!(near, "{case}: {found:?}, not {expected}");
}

/// An exact MATCH takes wildcards. Excel's results: codcel-tests/crud-rows/saved.tsv.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn match_finds_wildcards() {
    let table = quarters("wildcards").await;
    let format = ValueFormat::from_language("en-US");
    for (value, columns, row, position) in [
        ("?y", "name", 0, Some(3)),
        ("*z", "name", 0, None),
        ("C~y", "name", 0, Some(3)),
        ("1*", "q_1", 0, None),
        ("an*", "name,q_1,q_2", 2, Some(1)),
    ] {
        let found = table
            .match_table(value, Some(0), columns, row, &format)
            .await;
        assert_eq!(found.ok(), position.map(Value::I32), "{value} in {columns}");
    }
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn totals_of_a_table_are_excel_s() {
    let schema = Schema::new(vec![
        Field::new("size", DataType::Utf8, true),
        Field::new("amount", DataType::Int32, false),
    ]);
    // `size` has numbers, a text and a blank cell, so it is a text column.
    let full: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["10", "", "n/a", "20"])),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
    ];
    let none: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(Vec::<&str>::new())),
        Arc::new(Int32Array::from(Vec::<i32>::new())),
    ];
    let full = load("sizes", schema.clone(), full).await;
    let none = load("no_sizes", schema, none).await;
    let (functions, format) = (TableFunctions::none(), ValueFormat::from_language("en-US"));
    let input = Input::new("", format.clone());
    for (aggregate, sizes, empty) in [
        (SqlAggregate::Sum, 30.0, Some(0.0)),
        (SqlAggregate::Average, 15.0, None),
        (SqlAggregate::Min, 10.0, Some(0.0)),
        (SqlAggregate::Max, 20.0, Some(0.0)),
        (SqlAggregate::CountNumbers, 2.0, Some(0.0)),
    ] {
        let case = format!("{aggregate:?}");
        let modifiers = SqlModifiers {
            aggregate: Some(aggregate),
            ..Default::default()
        };
        let found = full
            .select_all_with_modifiers("size", &functions, &input, &format, &modifiers)
            .await;
        assert_near(&found.unwrap(), sizes, &case);
        for column in ["size", "amount"] {
            let found = none
                .select_all_with_modifiers(column, &functions, &input, &format, &modifiers)
                .await;
            match empty {
                Some(expected) => assert_near(&found.unwrap(), expected, &case),
                None => assert!(found.unwrap_err().to_string().contains("#DIV/0!"), "{case}"),
            }
        }
    }
    let rows = none
        .select_all("size, amount", &functions, &input, &format)
        .await;
    assert_eq!(rows.unwrap(), Value::AreaValue(vec![]));
}

/// A column of text with numbers in it, which the Parquet file marks as one: its cells have their
/// types, and conditions compare by them. The row itself is still read as text.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn the_cells_of_a_mixed_column_have_their_types() {
    let metadata = HashMap::from([("codcel.mixed".to_string(), "true".to_string())]);
    let schema = Schema::new(vec![
        Field::new("c0", DataType::Utf8, false),
        Field::new("mixed", DataType::Utf8, false).with_metadata(metadata),
        Field::new("code", DataType::Utf8, false),
        Field::new("place", DataType::Int32, false),
    ]);
    let cells = vec!["7", "x", "true", "", "12.5"];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
        Arc::new(StringArray::from(cells.clone())),
        Arc::new(StringArray::from(cells)),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
    ];
    let table = load("mixed", schema, columns).await;
    let (functions, format) = (TableFunctions::none(), ValueFormat::from_language("en-US"));
    let input = Input::new("", format.clone());

    let rows = table
        .select_all("mixed,code", &functions, &input, &format)
        .await
        .unwrap();
    let Value::AreaValue(rows) = rows else {
        panic!("not a grid: {rows:?}")
    };
    let types: String = rows
        .iter()
        .map(|row| match row[0] {
            Value::F64(_) => 'n',
            Value::Bool(_) => 'b',
            Value::None => '-',
            _ => 't',
        })
        .collect();
    assert_eq!(types, "ntb-n");
    assert!(rows.iter().all(|row| matches!(row[1], Value::String(_))));

    for (operator, value, places) in [
        (">", Value::I32(7), vec![2, 3, 5]),
        ("=", Value::I32(7), vec![1]),
        ("<", Value::I32(8), vec![1, 4]),
        ("=", Value::Bool(true), vec![3]),
        (">", Value::String("w".to_string()), vec![2, 3]),
    ] {
        let case = format!("{operator} {value:?}");
        let condition = Condition::new(
            ConditionValue::new_columns("mixed", false),
            operator,
            ConditionValue::new_value(value, false),
        );
        let found = table
            .filter(condition, "", "place", &functions, &input, &format)
            .await
            .unwrap();
        let Value::AreaValue(rows) = found else {
            panic!("{case}: {found:?}")
        };
        let found: Vec<i32> = rows
            .iter()
            .map(|row| row[0].i32(&format).unwrap())
            .collect();
        assert_eq!(found, places, "{case}");
    }
}

/// SUMIF and COUNTIF of the rows put together by value are those of the cells themselves.
#[tokio::test]
#[ignore = "needs a PostgreSQL server and CODCEL_POSTGRESQL_URL"]
async fn totals_by_value_are_those_of_the_cells() {
    let texts = [
        Some("Bath"),
        Some("BATH"),
        Some("bath "),
        Some("Bathwick"),
        Some("a*b"),
        Some("it's"),
        Some("Zürich"),
        Some("ZÜRICH"),
        Some("7"),
        Some("7.0"),
        Some("007"),
        Some("true"),
        Some("*F*unknown"),
        Some("*N*7"),
        Some("50%"),
        Some("#N/A"),
        Some(""),
        None,
    ];
    let numbers = [
        Some(7.0),
        Some(-3.5),
        Some(0.0),
        None,
        Some(1e12),
        Some(f64::NAN),
        Some(7.0),
        Some(12.25),
        None,
        Some(0.1),
        Some(5.0),
        Some(6.0),
        Some(-0.0),
        Some(8.0),
        Some(9.0),
        Some(10.0),
        Some(11.0),
        Some(13.0),
    ];
    let mixed = [
        Some("7"),
        Some("x"),
        Some("true"),
        Some(""),
        Some("12.5"),
        Some("007"),
        None,
        Some("X"),
        Some("-1"),
        Some("7"),
        Some("false"),
        Some("xy"),
        Some("0"),
        Some("y"),
        Some("2"),
        Some("3"),
        Some("4"),
        Some("5"),
    ];
    let marked = |name: &str, mark: &str| {
        let metadata = HashMap::from([(mark.to_string(), "1".to_string())]);
        Field::new(name, DataType::Utf8, true).with_metadata(metadata)
    };
    let schema = Schema::new(vec![
        Field::new("c1", DataType::Utf8, true),
        Field::new("c2", DataType::Float64, true),
        Field::new("c3", DataType::Int32, true),
        Field::new("c4", DataType::Boolean, true),
        marked("c5", "codcel.mixed"),
        marked("c6", "codcel.text"),
        Field::new("c7", DataType::Float64, true),
    ]);
    let whole = numbers.map(|number| number.filter(|n| n.abs() < 1e6).map(|n| n as i32));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(texts.to_vec())),
        Arc::new(Float64Array::from(numbers.to_vec())),
        Arc::new(Int32Array::from(whole.to_vec())),
        Arc::new(BooleanArray::from_iter(
            (0..18).map(|n| (n % 3 != 0).then_some(n % 2 == 0)),
        )),
        Arc::new(StringArray::from(mixed.to_vec())),
        Arc::new(StringArray::from(texts.to_vec())),
        Arc::new(Float64Array::from_iter(
            (0..18).map(|n| (n != 4).then(|| 2f64.powi(n))),
        )),
    ];
    let table = load("by_value", schema, columns).await;
    // As a generated project reads a cell.
    let blank = |cell: Value| match cell {
        Value::String(text) if text.is_empty() => Value::None,
        cell if cell.is_none() => Value::None,
        cell => cell,
    };
    let format = ValueFormat::default();
    let (input, functions) = (Input::new("", format.clone()), TableFunctions::none());
    let cells = |column: &'static str| {
        let (table, input, functions, format) = (&table, &input, &functions, &format);
        async move {
            let cells = table
                .select_all(column, functions, input, format)
                .await
                .unwrap();
            let cells = cells.into_area_of_value().unwrap().into_iter();
            Value::AreaValue(
                cells
                    .map(|row| row.into_iter().map(blank).collect())
                    .collect(),
            )
        }
    };
    let mut conditions = vec![
        Value::None,
        Value::I32(7),
        Value::Bool(true),
        Value::F64(-3.5),
    ];
    conditions.push(Value::VecValue(vec![
        Value::I32(7),
        Value::String("Bath".to_string()),
    ]));
    for value in [
        "",
        "7",
        "0",
        "-3.5",
        "Bath",
        "bath*",
        "*ATH*",
        "?ath",
        "a~*b",
        "it's",
        "zürich",
        "ZÜ*",
        "true",
        "#N/A",
        "50%",
        "x",
        "12.5",
        "6.5",
        "*",
        "*F*unknown",
    ] {
        for operator in ["", "=", "<>", "<", "<=", ">", ">="] {
            conditions.push(Value::String(format!("{operator}{value}")));
        }
    }
    // The numbers of a result, one for each condition when there are several.
    let numbers = |result: Result<Value, Box<dyn Error + Send + Sync>>| -> Vec<String> {
        let number = |value: &Value| match value {
            Value::Error(error) => err_to_box(*error).to_string(),
            // 0 and -0 are the same number.
            value => (value.f64(&format).unwrap() + 0.0).to_string(),
        };
        match result {
            Ok(Value::VecValue(results)) => results.iter().map(number).collect(),
            Ok(result) => vec![number(&result)],
            Err(error) => vec![error.to_string()],
        }
    };
    let amounts = [("c7", cells("c7").await), ("c2", cells("c2").await)];
    let mut ranges = Vec::new();
    for column in ["c1", "c2", "c3", "c4", "c5", "c6"] {
        ranges.push((column, cells(column).await));
    }
    // One condition, and two on the same column or on others.
    let mut cases = Vec::new();
    for (index, range) in ranges.iter().enumerate() {
        for (place, condition) in conditions.iter().enumerate() {
            cases.push(vec![(range, condition)]);
            for (step, other) in [(7, index), (11, index + 1), (30, index + 3)] {
                let other = &ranges[other % ranges.len()];
                let second = &conditions[(place + step) % conditions.len()];
                cases.push(vec![(range, condition), (other, second)]);
            }
        }
    }
    for case in cases {
        let mut columns: Vec<(&str, Vec<Value>)> = Vec::new();
        for ((column, _), condition) in &case {
            match columns.iter_mut().find(|(name, _)| name == column) {
                Some((_, conditions)) => conditions.push((*condition).clone()),
                None => columns.push((*column, vec![(*condition).clone()])),
            }
        }
        let any: Vec<(&str, Vec<Value>)> =
            columns.iter().map(|(name, _)| (*name, vec![])).collect();
        let pairs = |range: &dyn Fn(&str) -> Value| {
            let pairs = case
                .iter()
                .flat_map(|((column, _), condition)| [range(column), (*condition).clone()]);
            Value::VecValue(pairs.collect())
        };
        let raw = |name: &str| {
            ranges
                .iter()
                .find(|(column, _)| *column == name)
                .unwrap()
                .1
                .clone()
        };
        for (total, amounts) in &amounts {
            for columns in [&columns, &any] {
                let groups = table
                    .totals_by_value(columns, Some(total), &functions, &input, &format)
                    .await
                    .unwrap()
                    .unwrap();
                let part = |index: usize| {
                    let cells = groups.iter().map(|group| vec![blank(group[index].clone())]);
                    Value::AreaValue(cells.collect())
                };
                let last = columns.len();
                let grouped = pairs(&|name| {
                    part(
                        columns
                            .iter()
                            .position(|(column, _)| *column == name)
                            .unwrap(),
                    )
                });
                let of = |index| numbers(sum_ifs(part(index), grouped.clone(), false, &format));
                let conditions: Vec<_> = case.iter().map(|((column, _), c)| (column, c)).collect();
                let name = format!("{total} for {conditions:?}: {groups:?}");
                assert_eq!(
                    of(last),
                    numbers(count_ifs(pairs(&raw), &format)),
                    "COUNTIFS {name}"
                );
                let sums = of(last + 2);
                let expected = numbers(sum_ifs(amounts.clone(), pairs(&raw), false, &format));
                assert_eq!(sums, expected, "SUMIFS {name}");
                let averages: Vec<String> = sums
                    .into_iter()
                    .zip(of(last + 1))
                    .map(
                        |(sum, count)| match (sum.parse::<f64>(), count.parse::<f64>()) {
                            (Ok(_), Ok(0.0)) => err_to_box(ExcelError::Div0).to_string(),
                            (Ok(sum), Ok(count)) => (sum / count).to_string(),
                            _ => sum,
                        },
                    )
                    .collect();
                let expected = numbers(average_ifs(amounts.clone(), pairs(&raw), false, &format));
                assert_eq!(averages, expected, "AVERAGEIFS {name}");
                // The least of a group with an error is the error, which its total has.
                let extreme = |index: usize| {
                    let cells = groups.iter().map(|group| {
                        let is_error =
                            matches!(group[last + 2], Value::F64(total) if total.is_nan());
                        vec![group[if is_error { last + 2 } else { index }].clone()]
                    });
                    Value::AreaValue(cells.collect())
                };
                let least = numbers(min_ifs(extreme(last + 3), grouped.clone(), false, &format));
                let expected = numbers(min_ifs(amounts.clone(), pairs(&raw), false, &format));
                assert_eq!(least, expected, "MINIFS {name}");
                let greatest = numbers(max_ifs(extreme(last + 4), grouped.clone(), false, &format));
                let expected = numbers(max_ifs(amounts.clone(), pairs(&raw), false, &format));
                assert_eq!(greatest, expected, "MAXIFS {name}");
            }
        }
    }
    // Cells that a total skips, or that are its error, are for the caller to read.
    for total in ["c1", "c4", "c5"] {
        let any = [("c2", vec![])];
        let groups = table.totals_by_value(&any, Some(total), &functions, &input, &format);
        assert!(groups.await.unwrap().is_none(), "{total}");
    }
}
