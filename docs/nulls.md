# Nulls: how they work

Status: **implemented.** This page is the design behind the rules in
[section 5.5 of the language reference](language.md#55-nulls), and the reasons for them.

## 1. Principles

1. **A column opts in.** A column is either nullable or not. A column that is not nullable behaves
   exactly as it did before nulls existed, so nothing written for non-nullable columns changed
   meaning.
2. **No silent defaults.** A null is never read back as `0`, `false` or `""`.
3. **Types carry the answer.** The binder knows which expressions can be null, and the result schema
   marks those columns nullable, so a caller can tell from the query.
4. **A null cannot arrive by accident.** A column that is not nullable rejects a null with an error
   that names the column, instead of letting it fail later inside an operator.

## 2. Declaring a nullable column

- **Records.** A `String` component is a nullable column, and so is a boxed `Long`, `Integer`,
  `Double` or `Boolean` (of the matching type). Mark one `@NonNull` (`dev.leat.batch.NonNull`, kept
  at runtime so it can be read by reflection) to make it non-nullable. Any other reference type is
  always nullable, because queries do not compute with it and it has no default value, and
  `@NonNull` on one is an error. `long`, `int`, `double` and `boolean` are never nullable.
- **Schema builder.** `addLong(name, true)` and the same for `addInt`, `addDouble` and
  `addBoolean`. `addObject(name, type)` is nullable, and `addObject(name, String.class, false)` is
  not. Only a `String` object column can be non-nullable.
- **Event time.** The event-time column cannot be nullable (`Ingest` throws `SchemaException`, and a
  query reports `E110`), because every row needs a time.

Strings are nullable by default because a missing string is the commonest gap in real data, and
because a reference in Java can be null anyway. Java cannot mark a `String` non-nullable by its
type, so opting out takes an annotation, while boxed types are already read as "maybe missing".
`Optional<T>` components were rejected: Java advises against it for fields.

## 3. Storage

A nullable column keeps a `BitVector` of validity next to its values: bit `i` set means row `i` is
null. The value in a null row is meaningless. Recycled batches keep stale values, so no operator may
read a value without checking its bit.

Non-nullable columns have no bit vector and cost nothing extra. Everything that copies rows (batch
copy, the reorder buffer, a join, a union, a projection) copies the bit with the value.

## 4. Query semantics

SQL's three-valued logic, with `unknown` as the third value.

- **Literals and tests.** `NULL`, `x IS NULL`, `x IS NOT NULL`, `COALESCE(a, b, ...)`.
- **Typing `NULL`.** A bare `NULL` has the type of whatever it is next to. Where nothing gives it a
  type (`SELECT NULL`, `COALESCE(NULL, NULL)`, `GROUP BY NULL`) the query is rejected with `E113`.
- **Comparison and arithmetic.** If either operand is null the result is null.
- **Logic.** `false AND unknown` is false, `true OR unknown` is true, `NOT unknown` is unknown, and
  everything else involving unknown is unknown.
- **`WHERE` and `ON`.** Keep a row only if the condition is true.
- **Evaluation order.** An expression is asked whether it is null before its value is computed, and
  a value is computed only for a row where it is not null. This matters for division: a null divisor
  leaves a meaningless `0` in its slot, and dividing by it must not fail the query.
- **Result columns.** Nullable when any operand can be null, except `COALESCE` (nullable only if
  every argument is) and `IS [NOT] NULL` (never).

## 5. Aggregates, grouping and joins

| | Behaviour |
|---|---|
| `COUNT(*)` | counts events |
| `COUNT(x)` | counts events where `x` is not null; for a column that is never null this is `COUNT(*)` |
| `SUM`, `AVG`, `MIN`, `MAX` | skip nulls; null if every input is null; `AVG` divides by the non-null count |
| `GROUP BY x` | all nulls fall into one group |
| join keys | a null key matches nothing, not even another null, and the row is not remembered |

A window with no events is never emitted, so an aggregate over a non-nullable column is never null.
`COUNT` is never null.

## 6. Java API

- **`Row.isNull(name)`** and `isNull(index)`. `getLong`, `getInt`, `getDouble` and `getBoolean` throw
  `NullPointerException` naming the column when it is null. `getString` and `getObject` return
  `null`, the natural Java answer for a reference.
- **`RowWriter`.** `setNull(column)` on a nullable column; on any other column it throws
  `SchemaException`. An unset nullable column is null, and any other starts from `0`, `false` or `""`.
  A setter on a nullable column makes it non-null again.
- **`RecordWriter`.** A `null` in a boxed or `String` component writes a null. A `null` in a
  component that is not nullable throws `SchemaException` naming the column, and the partly written
  row is overwritten by the next record.
- **Raw batches.** The advanced API reads `Column.isNull(row)` and `Column.nulls()`. A raw batch
  that puts a null into a column that is not nullable is outside the contract.

## 7. What changed for existing code

- A `String` column is now nullable by default, so a null string is a real null: it passes through
  `SELECT`, forms its own `GROUP BY` group, and compares as unknown. Before, it passed through those
  two and then failed with a bare `NullPointerException` in a comparison or in `MIN`/`MAX`.
  An unset string is `null`, not `""`, unless it is marked `@NonNull`.
- `Schema.of` accepts boxed `Long`, `Integer`, `Double` and `Boolean` (nullable columns) where it
  used to reject them. `short`, `byte`, `char`, `float` and their boxed forms are still rejected.
- `NULL` and `IS` are reserved words, and `E113` is a new error code.
- A join no longer matches two `null` keys. It used to, for object columns.

## 8. Not done

- Outer joins, which would be the main source of nulls that no column declared.
- `CASE`, `NULLIF`, and `CAST`, which have their own null rules.
- Ordering nulls, because there is no `ORDER BY`.
- Typed results (`onRow(Summary.class, ...)`) mapping boxed result components to nullable columns.
