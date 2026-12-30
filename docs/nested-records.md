# Nested records: design

Status: implemented. The [language reference](language.md) and the [user guide](guide.md) describe the result; this document records why it works this way.

Before this design, a record component whose type is another record became an opaque `OBJECT` column. A query could select it or group by it, but not read a field inside it. This design makes the fields of nested records ordinary columns that queries can filter, group, aggregate and join on.

## Example

```java
record Venue(String name, String country) {}
record Trade(long ts, String symbol, Venue venue, double price) {}
```

```sql
SELECT symbol, venue.name, AVG(price) AS avg_price
FROM trades
WHERE venue.country = 'US'
GROUP BY symbol, venue.name, TUMBLE(1s)
```

## Approach: flatten into columns

The engine is columnar, so nested records are flattened when the schema is built. `Schema.of(Trade.class)` produces:

```
ts LONG, symbol STRING, venue.name STRING, venue.country STRING, price DOUBLE
```

- Columns appear in declaration order, depth first. A record inside a record inside a record becomes `a.b.c`.
- The dot is part of the column's name. Everything that finds columns by name (`Row.getString("venue.name")`, `RowWriter` setters, `Schema.indexOf`) sees the flat name and needs no change.
- After flattening there are no records in the engine, only primitive columns and strings and `OBJECT` columns for other classes. No operator and no checkpoint needs to know that records existed.

### What is flattened

A component whose type is a record is flattened, at any depth. Everything else keeps today's mapping: primitives, boxed numbers, `String`, and `OBJECT` for any other class (`Instant`, `UUID`, enums, collections, and so on). A `List<Venue>` stays an opaque `OBJECT` column. Only a component declared as a record type is flattened.

This is a change of behaviour for a stream whose record already has a record-typed component: the column that was one opaque value becomes several. The library has not been released, so this does not break published code. A record that must stay opaque has no escape hatch in this design, and none is planned.

### Nullability

- A nested record may be null. All of its flattened columns are then null.
- Because of that, every column under a nullable record is nullable, even if the leaf is declared `@NonNull`.
- A record component marked `@NonNull` is allowed, and means the record is always present: its leaves then keep their own nullability. Today `@NonNull` on a component of another class is a `SchemaException` ("has no default value"). For records that rule is lifted, because the record itself is not stored.
- Writing a null for a `@NonNull` record is an error, in the same way as writing a null for any other `@NonNull` component.

### Errors when the schema is built

All are `SchemaException`, and each message names the path, for example `Trade.venue.address`:

- A record with no components, at any depth. This is already the rule for a top-level record.
- A record that contains itself, directly or through other records. Flattening would never end.
- Two flattened columns with the same name, for example a nested `venue.name` and a top-level column that the schema builder was given as `"venue.name"`.

## The SQL language

### Column paths

A column reference is a dotted path:

```sql
venue.name
t.venue.name            -- with an alias
t.venue.address.city
```

The parser accepts any number of segments. Resolution of a path `p1.p2....pn`:

1. If `p1` is the name or alias of a stream in the query's `FROM` or `JOIN`, it is the qualifier, and `p2....pn` is the column path in that stream.
2. Otherwise the whole path is a column path, looked up in every stream of the query.

This is today's rule with the extra case in step 2. Today a path with an unknown first segment is `E102` ("unknown table or alias"); it becomes a lookup, and fails with `E102` only if no stream has that column.

A stream name or alias that is the same as the first segment of a nested column path wins, because step 1 comes first. To read the nested column in that case, write it with the alias: `t.venue.name`. This is the same rule as for any other clash today.

A quoted identifier is a single segment, so `"venue.name"` is the flattened column in one piece. Both spellings are the same column. Quoting is also how a column is named where only a single identifier is accepted, such as `USE TIMESTAMP "meta.ts"` and `withDefaultTimeColumn("meta.ts")`.

### Whole-record references

`SELECT venue` names a record, not a column, and there is no single value to return. It is rejected with a new error:

> `E114` A name refers to a record, not a column. Select its fields, such as `venue.name`, or write `venue.*`.

The same applies anywhere a value is expected: `WHERE venue = ...`, `GROUP BY venue`, a join condition. Nothing is compared or grouped as a whole record.

### SELECT *

`SELECT *` expands to every flattened column, in schema order, with the flat name as the output name:

```
ts, symbol, venue.name, venue.country, price
```

In a join the alias goes in front of the path: `t.venue.name`. This follows the existing rule that a join's `SELECT *` qualifies every column.

### SELECT p.*

`SELECT venue.*` expands to the fields of one record, in order: `venue.name, venue.country`. With an alias, `t.venue.*`. A path that does not name a record is `E102`. `p.*` can be mixed with other items, and `COUNT(venue.*)` is not valid (a syntax error, as for any `*` argument other than `COUNT(*)`).

An existing rule applies unchanged: two output columns with the same name are `E108`, so `SELECT venue.*, venue.name` fails and `venue.name AS v` fixes it.

### Output names

An unaliased `venue.name` item is named `venue.name`. An aliased item uses its alias. Result rows are flat: `row.getString("venue.name")`. Rebuilding nested records in results is not part of this design. Typed results (`onRow(Summary.class, ...)`) exist, but do not rebuild nested records yet: a record component is refused.

### Aggregates, windows, joins

Nothing special. A nested leaf is a column, so `SUM(venue.fee)`, `GROUP BY venue.name`, `MIN`, `MAX`, `COUNT` over a nested column, and `JOIN ... ON a.venue.name = b.venue.name` follow the existing rules for the leaf's type, including null handling. A group by a column that is null because the record is null groups the nulls together, the same as any null group key today.

### Event time

The default time column and `USE TIMESTAMP` name a flattened column, so a time column may be nested: `withDefaultTimeColumn("meta.ts")` and `USE TIMESTAMP "meta.ts"`. The existing rule still applies: it must be `LONG` or `INT` and not nullable. A nested leaf is not nullable only if no record above it is nullable, so event time inside a nullable record is `E110`. This is a consequence of the nullability rule above and needs no extra code.

## Writing records

`RecordWriter` reads the nested fields through method handles built once when the writer is made, as it does for flat records. Each leaf gets a chain of accessors. When an intermediate record is null, the leaf's accessor is skipped and the column is set null. One call to the top-level accessor per record is shared by the leaves under it, so a record is read once and not once per field.

`RecordWriter.of` still checks that the record's flattened schema equals the stream's schema. `RowWriter` is unchanged: callers that use it write the flattened column names directly.

## Documentation

- `docs/language.md`: path syntax and resolution, `p.*`, `SELECT *` expansion, `E114`, and the nested-time-column rule.
- `docs/guide.md`: the record section describes flattening, nullability and the `@NonNull` rule.

## Testing

- **Schema:** flat record unchanged; nested records at depth 1, 2 and 3; mixed with `OBJECT` columns; the three schema errors with paths in the messages; `@NonNull` on a record and the nullability of its leaves in each case.
- **Writing:** a nested record round-trips every leaf type; a null record writes nulls in all its columns; a null in the middle of a deeper chain; a private record.
- **Queries:** select, filter, arithmetic, `IS NULL`, `COALESCE` on nested leaves; `GROUP BY` and each aggregate; a join on a nested key; windows over nested columns.
- **Name resolution:** alias wins over a column path of the same first segment; the qualified form reaches the column; the quoted form; unknown paths and partial paths (`venue` alone, `venue.zip`) give `E102` or `E114`.
- **Star forms:** `SELECT *` single stream and join, `p.*`, mixed with other items, and the `E108` clash.
- **Event time:** a nested time column, and one under a nullable record (`E110`).
- **Correctness:** a randomised comparison against a plain Java loop over nested records, as in the existing filter test.

As with other tests in this project, each rule is checked by temporarily breaking the code and confirming a test fails.

## Plan

1. Schema flattening, the `@NonNull` rule and the `SchemaException` cases, with `RecordWriter` support and tests.
2. Parser and binder: paths, resolution, `E114`, and event time.
3. `SELECT *` expansion and `p.*`.
4. User guide and language reference.

All four steps are done.

## Effect on checkpointing

Flattening means a checkpoint never holds a record. The checkpointing design therefore does not need a record encoding, and its supported types stay the fixed list of primitives, strings and common `java.time`, `UUID`, `BigDecimal` and `byte[]` values. The records section of that design should be removed when this one is accepted.

## Open questions

- **Opaque records.** A record that must stay one value has no escape hatch here. Is that acceptable, or should a marker annotation exist?
- **`@NonNull` on a record.** Is it needed in the first version, or is "every leaf under a record is nullable" enough?
