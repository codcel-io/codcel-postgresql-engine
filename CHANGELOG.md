<!--
SPDX-FileCopyrightText: Copyright (c) 2026 Codcel
SPDX-License-Identifier: MIT OR Apache-2.0
-->

# Changelog

## 0.2.2 (unreleased)

### Changed

- A table that the engine makes has one more column, `codcel_row_number`, with an index. PostgreSQL
  fills it in: rows of the file come first, in the file's order, then rows added later. The engine
  never returns it. A table made by an earlier version keeps working without it, and its rows have no
  fixed order, as before. Drop the table to have it made again from its Parquet file: rows added or
  changed in the database are lost.

### Fixed

- `SORT` and `UNIQUE` of a table's rows follow Excel: text is sorted whatever its case, and rows that are equal stay in
  the table's order. The database sorted them, with capitals first. A sort column that the rows do not have is `#VALUE!`.
  Blank cells are last, whichever the order, and `UNIQUE` ignores the case of text.
- `INDEX` of a whole column (row 0) gives a column, and of a whole row (column 0) a row. Both were lists, which
  `TAKE`, `ROWS` and `HSTACK` read as one row and calculations with a range as a column.
- `MATCH` and `XMATCH` give the right row number, `VLOOKUP`, `XLOOKUP` and `MATCH` find the first of
  several equal values, and `INDEX` by row number reads the right row. PostgreSQL can start to read a large
  table anywhere, and an updated row moves. Whole columns and filtered rows come in the table's order too.
- `VLOOKUP` finds text whatever its case, as `MATCH` and `XLOOKUP` do.
- Text such as `nan`, `inf` or `infinity` looked for in a table is text. It was read as a number.
- A Parquet file is loaded in its order, and not all of it is held in memory. Parts of a large one
  were loaded in any order.
- A table with 33 or more columns and 2,000 or more rows loads. It failed with "too many
  arguments for query".
- A load that fails leaves no table. An empty one was left, which counted as loaded the next time.
  Several servers that start at the same time load a table once.
- A column whose cells are all text is compared as text when the Parquet file marks it (field metadata
  `codcel.text`): the text `"7"` is not equal to the number 7, and totals leave it out, as in Excel.
- The numbers and booleans in a column of text are returned as what they are, when the
  Parquet file marks the column (field metadata `codcel.mixed`). They were text. `read_row` still gives the text.
- A number or a boolean in a column of text is returned as what it is, not as text,
  when it is marked (`typed_cell` in `codcel-table-engine`).
- `VLOOKUP` and `HLOOKUP` without their last argument find the nearest value, not the
  exact one. Of several equal values, an approximate lookup finds the one Excel finds.
- Lookups along a row that goes on after the table's last column have blank cells there.
- `MATCH` along a row that is not sorted gives Excel's result. Down a column it still
  finds the nearest value, because the database does not keep the rows in an order.
- `MATCH` with match type 0 takes the wildcards `*` and `?` in text.
- `XLOOKUP` and `XMATCH` down a column find what Excel finds:
  - searching last to first gives the last match. `XLOOKUP` failed with an SQL
    error, for a column `c1` the table does not have;
  - "next larger" and "next smaller" give the nearest value, not the first one;
  - wildcards (match mode 2) work;
  - a blank lookup value (`BLANK_LOOKUP_VALUE`) finds a blank cell;
  - boolean columns can be searched.
- `XLOOKUP` and `XMATCH` along a row find what Excel finds. "Next smaller" and
  "next larger" were the wrong way round, the position was wrong for a row that is
  not sorted, a blank cell moved the cells after it, and wildcards gave not found.
  `XLOOKUP` failed with an SQL error, for a column `c0` the table does not have.
- `INDEX` of all rows and columns works for columns that are not text.
- `XLOOKUP` with text for a column of numbers gives not found. The text went into
  the SQL query without quotes, which was an error and allowed SQL injection.
- The values of a row returned by a lookup keep the order of their columns.
- A table with a blank cell in an optional column of numbers loads. PostgreSQL
  refused the blank, which was sent as text.
- A table without rows can be read. It gives no rows, where it was an error, and
  the `AVERAGE` of its columns is `#DIV/0!`, where it was 0.
- `SUM`, `AVERAGE`, `MIN` and `MAX` count the numbers in a column of numbers and
  text, or with blank cells, which is stored as text.
- `SUM`, `AVERAGE`, `MIN`, `MAX` and `COUNT` of a `FILTER` or a table work for
  whole numbers, as in `=MAX(FILTER(C2:C9,C2:C9>0))`. They failed because
  PostgreSQL gives the result another type.
- `COUNTA` over several columns counts cells, not rows, and `COUNT` counts only
  numbers.
- Two tables that create their database at the same moment no longer fail.

### Added

- `totals_by_value`, with which `SUMIF`, `COUNTIF`, `AVERAGEIF`, `SUMIFS`, `COUNTIFS`, `AVERAGEIFS`,
  `MAXIFS` and `MINIFS` no longer read every cell of their columns.

## 0.2.1 - 2026-12-21

Requires `codcel-calculation-engine` 0.2.1 and `codcel-table-engine` 0.2.1.

### Changed

- Dependencies updated.

## 0.2.0 - 2026-12-13

Requires `codcel-calculation-engine` 0.2.0 and `codcel-table-engine` 0.2.0.

### Changed

- Table lookup errors have their Excel kind: a lookup that finds nothing is
  `#N/A`, and a position outside the table is `#REF!`.
- FILTER with no matching rows and no if_empty raises `#CALC!`, as the
  calculation engine does, instead of returning the error's text.
- Dependencies updated for security advisories.

## 0.1.10

Requires `codcel-calculation-engine` 0.1.10 and `codcel-table-engine` 0.1.10.

### Changed

- **The crate denies `clippy::unwrap_used`, `clippy::expect_used` and
  `clippy::panic`**, and production code contains none of them.

### Fixed

- `XLOOKUP` with binary-search mode `2` or `-2` panicked when the column held a
  floating-point `NaN`. Values are now ordered with a total order.
