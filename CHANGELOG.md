<!--
SPDX-FileCopyrightText: Copyright (c) 2026 Codcel
SPDX-License-Identifier: MIT OR Apache-2.0
-->

# Changelog

## 0.2.2 (unreleased)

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
