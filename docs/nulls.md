# Nulls: design

Status: **proposed, not implemented.** Leat has no nulls today. This page says what is planned
for after the first release, and what should change before it.

## 1. What happens today

The query language has no null: no `NULL` literal, no `IS NULL`, no `COALESCE`. Numbers and
booleans always have a value. Strings are different by accident. An unset string in `RowWriter`
is Java `null`, and a record with a `null` string field writes a `null`. What the engine does
with it, checked on 2026-12-23:

| Query | Result with one `null` string |
|---|---|
| `SELECT name FROM s` | works, the row has `null` |
| `GROUP BY name` | works, `null` forms its own group |
| `WHERE name = 'a'` (or `<>`, `<`) | `NullPointerException` from inside the engine |
| `MAX(name)` | `NullPointerException` from inside the engine |

So a string can be null on the way in and crash the query later. That is a bug against the
documented rule that there are no nulls, and it should be fixed before 0.1.0 (section 9).

## 2. Principles

1. **A column opts in.** A column is either nullable or not. Non-nullable columns behave exactly
   as they do now, so nothing written for 0.1.0 changes meaning.
2. **No silent defaults.** A null is never read back as `0`, `false` or `""`.
3. **Types carry the answer.** The binder knows which expressions can be null, and the result
   schema marks those columns nullable, so a caller can tell from the query.

## 3. Declaring a nullable column

- **Records.** A component of a boxed type (`Long`, `Integer`, `Double`, `Boolean`) is a nullable
  column of that type. Today these are rejected with a `SchemaException`; that stays until nulls
  exist. `long` stays non-nullable. Java cannot mark a `String` nullable by type, so a nullable
  string would need an annotation that Leat defines and keeps at runtime (open question A).
- **Schema builder.** A `nullable` flag per column, default false.
- **Streams.** Nothing else on `StreamDef` changes.

## 4. Storage

A nullable column has a validity bit per row, in a `BitVector` next to the values. The value slot
of a null row is unspecified (recycled batches keep stale values, so it must never be read
without checking the bit). Non-nullable columns have no bitmap and cost nothing extra.

## 5. Query semantics

SQL's three-valued logic, with `unknown` as the third value.

- **Literals and tests.** `NULL`, `x IS NULL`, `x IS NOT NULL`, `COALESCE(a, b, ...)`. `COALESCE`
  returns the first non-null argument, and its result is non-nullable when its last argument is.
- **Comparison and arithmetic.** If either side is null the result is null (`1 + NULL` is null,
  `NULL = NULL` is unknown, not true).
- **Logic.** `false AND unknown` is false, `true OR unknown` is true, `NOT unknown` is unknown,
  everything else involving unknown is unknown.
- **`WHERE`.** Keeps a row only if the condition is true. False and unknown both drop it.
- **Division by zero** stays a runtime error, as in section 10 point 8 of the language spec.
- **Result columns.** An expression is nullable if any operand is nullable (except `COALESCE`
  and `IS [NOT] NULL`, which are never null).

## 6. Aggregates and grouping

| | Behaviour |
|---|---|
| `COUNT(*)` | counts rows |
| `COUNT(x)` | counts rows where `x` is not null |
| `SUM`, `AVG`, `MIN`, `MAX` | skip nulls; the result is null if every input is null |
| `GROUP BY x` | all nulls fall into one group |

A window with no rows is never emitted, so an aggregate over a non-nullable column is never null.
`COUNT` is never null; it is `0` when every input is null.

## 7. Joins

A null join key never matches. `a.id = b.id` does not match two nulls. Outer joins are still not
in the language, so a null cannot appear because a row had no match.

## 8. Java API

- **`Row`.** `isNull(name)` and `isNull(index)`. The typed getters throw an unchecked exception
  that names the column when it is null, so a null is never read as a default.
- **`RowWriter`.** `setNull(column)` on a nullable column. An unset nullable column is null; an
  unset non-nullable column keeps its default (`0`, `false`, `""`). Writing a null to a
  non-nullable column is an error.
- **`RecordWriter`.** A `null` in a boxed component writes a null.
- **Raw batches.** The advanced API reads the validity bit directly; this is not stable.

## 9. Before 0.1.0: stop strings being null by accident

Even without nulls, the first release should not let a `null` reach the engine:

1. An unset string defaults to `""`, not `null`.
2. `RowWriter.setObject` and `RecordWriter` reject `null` with an error that names the column.
3. The guide's sentences saying an unset value is `null` for objects are corrected.
4. Tests cover a `null` record field and a `null` set through `RowWriter`.

This keeps the promise "no nulls" true, and it leaves the later opt-in a pure addition.

## 10. Compatibility

Adding nulls later does not change any query or program that uses only non-nullable columns.
What changes is that boxed record components and the `nullable` flag start to work. The new
`Row` methods are additions.

## 11. Open questions

- **A. Nullable strings.** An annotation Leat defines (kept at runtime) is the simplest way to
  mark a `String` component nullable. The alternatives are `Optional<String>` components, or
  making every `String` nullable. Which one?
- **B. Getters on null.** Throw, as proposed, or also offer `getLongOrNull`-style methods? Throwing
  keeps the core small.
- **C. `NULL` ordering.** Not needed while `ORDER BY` is not in the language, but `MIN` and `MAX`
  over strings must say where null falls. The proposal is that they skip it.
- **D. Typed results.** Result records with boxed components would map to nullable result
  columns; this ties into the planned typed results.
