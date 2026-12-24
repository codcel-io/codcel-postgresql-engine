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
use std::collections::HashMap;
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
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    let optional = schema.fields().iter().filter(|field| field.is_nullable());
    let optional = optional.map(|field| field.name().clone()).collect();
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let name = format!("{name}_{}", std::process::id());
    let path = directory.join(format!("{name}_xyz0.parquet"));
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = format!("{name}.parquet");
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
    .unwrap()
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
