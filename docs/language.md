# Leat query language, v0 draft

Status: **implemented, with open questions for review** (section 10). The parser, binder, planner
and engine follow this document, which remains the contract. For how to use them from Java see the
[user guide](guide.md). Where it is silent, the behavior is undefined and
should be added here before it is implemented.

The language is a small dialect of SQL for querying **streams**. A query reads one or two
registered input streams and produces an output stream of result rows.

## 1. Concepts

**Stream.** An unbounded sequence of events. Each stream is registered through the Java API with a
name, a schema (named, typed columns), a tick unit, ingest settings (section 6.4), and optionally a
default event-time column.

**Event time.** Time is measured in integer ticks. The tick unit (for example one millisecond) is
chosen when the stream is registered, and all streams in one query must use the same unit. An
event's time is the value of one **event-time column**, which must have type `LONG` or `INT` (this
document calls it `TIMESTAMP`). A query picks the column for each stream it reads with
`USE TIMESTAMP <column>` (section 4); if it does not, the stream's default column is used. A
stream registered without a default can only be read with `USE TIMESTAMP`.

**Result row.** A query's output is a stream. Each output row has the columns named in the
`SELECT` list, plus its own event time and, for windowed queries, a validity interval
(see section 6).

**Completeness.** A query never guesses that time has passed. Windows close, and results for them
are emitted, only when the input stream promises that no earlier events remain (a watermark, see
section 6.3). How those promises are produced is configured through the stream's ingest settings
(section 6.4), not written in SQL.

### 1.1 Ticks

Event times are plain `long` values. A **tick** is one step of that scale: the difference between
`5` and `6`. What a tick means in real time is declared when the stream is registered, as its
**tick unit** (for example one millisecond). The declaration is required and has no default,
because a wrong guess would not fail; it would silently give windows of the wrong size.

- **The unit must match the producer.** Leat cannot tell from a number what it counts. If a
  producer writes seconds and the stream is registered as milliseconds, queries run and give wrong
  results.
- **The unit is used only to convert durations.** `10s` becomes 10 ticks on a one-second stream
  and 10000 ticks on a one-millisecond stream. Ordering, comparison, joins, and watermarks work on
  the raw numbers.
- **Zero is the producer's zero.** Windows are aligned to the value `0`. Most sources count from
  1970-01-01 UTC, so a `1d` window then aligns to UTC days. A source with a different zero gets
  windows aligned to that zero.
- **Leat has no clock of its own.** Time moves only through event values and watermarks. If no
  events and no watermarks arrive, time stands still, which is why live and replayed input give
  identical results.

Common conventions:

| Source | Value means |
|---|---|
| Java `System.currentTimeMillis()`, `Instant.toEpochMilli()`, JavaScript `Date.now()` | milliseconds since 1970 |
| Kafka record timestamp (create time or log-append time) | milliseconds since 1970 |
| Unix `time()`, many database `UNIX_TIMESTAMP()` functions | seconds since 1970 |
| Python `time.time_ns()`, Go `UnixNano()` | nanoseconds since 1970 |

## 2. Examples

All examples use these streams, with a tick unit of one second so the numbers stay small. Both
have `ts` as their default event-time column, so no example needs `USE TIMESTAMP`.

```
trades(ts TIMESTAMP, symbol STRING, price DOUBLE, qty INT)
quotes(ts TIMESTAMP, symbol STRING, bid DOUBLE)
```

To read `trades` by a different column, a query writes `FROM trades USE TIMESTAMP tradeTime`.

### 2.1 Filter and project

```sql
SELECT symbol, price * qty AS value
FROM trades
WHERE qty >= 100
```

| Input `(ts, symbol, price, qty)` | Output `(symbol, value)` |
|---|---|
| `(1, 'A', 2.0, 50)` | no output, filtered by `WHERE` |
| `(2, 'B', 3.0, 100)` | `('B', 300.0)` at event time 2 |
| `(5, 'A', 2.5, 200)` | `('A', 500.0)` at event time 5 |

Without a window, each input row produces at most one output row, at the same event time. Output
is emitted as soon as the row is processed.

### 2.2 Tumbling window

```sql
SELECT symbol, COUNT(*) AS n, window_start, window_end
FROM trades
GROUP BY symbol, TUMBLE(10s)
```

Input events at ts = 1 (A), 3 (A), 4 (B), 11 (A), followed by a watermark at 20.

| symbol | n | window_start | window_end |
|---|---|---|---|
| A | 2 | 0 | 10 |
| B | 1 | 0 | 10 |
| A | 1 | 10 | 20 |

The window `[0, 10)` is emitted when the stream promises time 10 is complete. Rows from the same
window are in no particular order; rows from earlier windows come before rows from later ones.

### 2.3 Hopping window

```sql
SELECT COUNT(*) AS n, window_start
FROM trades
GROUP BY HOP(10s, 5s)
```

`HOP(size, slide)`. Windows start at every multiple of the slide. An event belongs to every window
that contains its time. Input events at ts = 6, 8, 12, then a watermark at 30.

| n | window_start |
|---|---|
| 2 | 0 |
| 3 | 5 |
| 1 | 10 |

Window `[0, 10)` holds 6 and 8. Window `[5, 15)` holds 6, 8, and 12. Window `[10, 20)` holds 12.
Window `[-5, 5)` holds nothing and is not emitted. Windows with no events are never emitted.

### 2.4 Session window

```sql
SELECT symbol, COUNT(*) AS n, window_start, window_end
FROM trades
GROUP BY symbol, SESSION(5s)
```

A session continues while each event arrives within the gap of the previous one. It ends one gap
after its last event. Input for symbol A at ts = 1, 3, 4, 20, 22, then a watermark at 40.

| symbol | n | window_start | window_end |
|---|---|---|---|
| A | 3 | 1 | 9 |
| A | 2 | 20 | 27 |

Sessions come out in order of their start. Sessions of different keys that start at the same time
come out in the order their first events arrived, however the events were batched.

### 2.5 Temporal join

```sql
SELECT t.symbol, t.price, q.bid
FROM trades AS t
JOIN quotes AS q ON t.symbol = q.symbol WITHIN 2s
```

A trade and a quote match when the key condition holds and their event times differ by at most the
`WITHIN` bound. Input: trade `(10, 'A', 5.0, 100)`; quotes `(9, 'A', 4.9)` and `(13, 'A', 5.1)`.

| symbol | price | bid | event time |
|---|---|---|---|
| A | 5.0 | 4.9 | 10 |

The second quote is three seconds after the trade, so it does not match. A joined row's event time
is the later of the two input event times.

### 2.6 Rejected queries

```sql
SELECT symbol, COUNT(*) FROM trades GROUP BY symbol
```
Rejected: an aggregate over an unbounded stream needs a window. See `E103`.

```sql
SELECT * FROM trades JOIN quotes ON trades.symbol = quotes.symbol
```
Rejected: a join must say how far apart events may be. See `E104`.

## 3. Lexical rules

- **Whitespace** separates tokens and is otherwise ignored.
- **Comments:** `--` to end of line, and `/* ... */` (not nested).
- **Keywords** are case-insensitive: `select`, `SELECT`, and `Select` are the same.
- **Identifiers** are case-sensitive and match `[A-Za-z_][A-Za-z0-9_]*`. A name may also be written
  in double quotes (`"my column"`) to allow other characters; a double quote inside is written `""`.
  An unquoted identifier may not be a reserved word.
- **Integer literals:** digits, such as `42`. A literal that does not fit in 32 bits has type `LONG`.
- **Decimal literals:** digits with a `.`, such as `2.5`. Type `DOUBLE`. No exponent form in v0.
- **String literals:** single quotes, with `''` for a quote inside: `'it''s'`.
- **Boolean literals:** `TRUE`, `FALSE`.
- **Null literal:** `NULL`. It has no type of its own; it takes the type of the value around it (section 5.5).
- **Duration literals:** an integer immediately followed by a unit letter, with no space:
  `500ms`, `10s`, `5m`, `2h`, `1d`. The units are `ms` (millisecond), `s` (second), `m` (minute),
  `h` (hour), and `d` (day), in lower case only. There is no month unit, so `m` always means
  minute; durations are exact. A duration is converted to ticks using the stream's tick unit, so
  with a one-millisecond tick `10s` is 10000 ticks. A duration that is not a whole number of ticks
  is an error (`E107`): `500ms` is rejected on a stream whose tick is one second.

Reserved words: `AND AS BETWEEN BY CASE ELSE END FALSE FROM GROUP HAVING HOP IS JOIN NOT NULL ON OR
SELECT SESSION THEN TRUE TUMBLE USE WHEN WHERE WITHIN`. `TIMESTAMP` is recognized only directly after `USE`, so it can still be used as
a column name.

## 4. Grammar

EBNF. `[ x ]` is optional, `{ x }` is zero or more, `|` is alternation, quoted text is a keyword
or symbol.

```
query         = "SELECT" select_list "FROM" source [ "WHERE" expr ] 
                [ "GROUP" "BY" group_list [ "HAVING" expr ] ] ;

select_list   = "*" | select_item { "," select_item } ;
select_item   = expr [ [ "AS" ] ident ] | path "." "*" ;

source        = table_ref [ "JOIN" table_ref "ON" expr "WITHIN" interval ] ;
table_ref     = ident [ [ "AS" ] ident ] [ "USE" "TIMESTAMP" ident ] ;

group_list    = group_item { "," group_item } ;
group_item    = window | expr ;
window        = "TUMBLE" "(" interval ")"
              | "HOP" "(" interval "," interval ")"
              | "SESSION" "(" interval ")" ;

expr          = or_expr ;
or_expr       = and_expr { "OR" and_expr } ;
and_expr      = not_expr { "AND" not_expr } ;
not_expr      = "NOT" not_expr | comparison ;
comparison    = additive [ comp_op additive | "BETWEEN" additive "AND" additive
                          | "IS" [ "NOT" ] "NULL" ] ;
comp_op       = "=" | "<>" | "<" | "<=" | ">" | ">=" ;
additive      = multiplicative { ( "+" | "-" ) multiplicative } ;
multiplicative= unary { ( "*" | "/" | "%" ) unary } ;
unary         = "-" unary | primary ;
primary       = literal | column_ref | function_call | case_expr | "(" expr ")" ;

case_expr     = "CASE" [ expr ] "WHEN" expr "THEN" expr { "WHEN" expr "THEN" expr }
                [ "ELSE" expr ] "END" ;

column_ref    = path ;
path          = ident { "." ident } ;
function_call = ident "(" [ "*" | expr { "," expr } ] ")" ;
literal       = integer | decimal | string | "TRUE" | "FALSE" | "NULL" | interval ;
interval      = integer_digits ( "ms" | "s" | "m" | "h" | "d" ) ;   (* one token, no space *)
ident         = unquoted_ident | quoted_ident ;
```

Notes:

- A `group_list` contains at most one `window`. The other items are grouping keys.
- `*` in a select list means every column of the source, in schema order, without the event-time
  column added again. In a join, `*` lists the left stream's columns and then the right's.
- A `path` is resolved as section 5.6 says. `path.*` lists the fields of a nested record.
- `AS` before a table alias or column alias may be omitted.
- `USE TIMESTAMP col` names the event-time column for that table reference. `col` is a column of
  the stream, written unqualified as a single `ident`, so a nested column is quoted:
  `USE TIMESTAMP "meta.ts"`. In a join, each side has its own.
- A table reference with no alias uses its stream name as its alias, so `FROM trades` allows both
  `price` and `trades.price`.
- A statement may end with an optional `;`.

## 5. Types and expressions

### 5.1 Types

| Type | Meaning | Storage (`ColumnType`) |
|---|---|---|
| `BOOLEAN` | true or false | `BOOLEAN` |
| `INT` | 32-bit signed integer | `INT` |
| `LONG` | 64-bit signed integer | `LONG` |
| `DOUBLE` | 64-bit floating point | `DOUBLE` |
| `STRING` | text | `OBJECT` (`String`) |
| `TIMESTAMP` | an instant, in ticks | `LONG` |
| `INTERVAL` | a duration, in ticks | `LONG` |

The type names are descriptive only. There is no `CAST` or type syntax in v0, so a query never writes one;
`INTERVAL` values come from duration literals such as `10s`.

A column can be declared nullable, and then any of these types can also be null. Section 5.5 says
how. A column that is not nullable never contains a null.

### 5.2 Conversions

Numeric types widen implicitly: `INT` to `LONG` to `DOUBLE`. Nothing else converts implicitly.
There is no `CAST` in v0. Comparing `STRING` to a number is an error.

### 5.3 Operators

| Operator | Operand types | Result |
|---|---|---|
| `+ - *` | numeric | the wider operand type |
| `/` | numeric | integer operands truncate toward zero; otherwise `DOUBLE` |
| `%` | `INT` or `LONG` | the wider operand type |
| `- x` | numeric | same type |
| `= <> < <= > >=` | two numerics, or two of the same other type | `BOOLEAN` |
| `AND OR NOT` | `BOOLEAN` | `BOOLEAN` (three-valued with nulls, section 5.5) |
| `x IS NULL`, `x IS NOT NULL` | any | `BOOLEAN`, never null |
| `x BETWEEN a AND b` | as for `<=` | `BOOLEAN`, inclusive at both ends |
| `TIMESTAMP + INTERVAL`, `TIMESTAMP - INTERVAL` | | `TIMESTAMP` |
| `TIMESTAMP - TIMESTAMP` | | `INTERVAL` |
| `INTERVAL + INTERVAL`, `INTERVAL - INTERVAL` | | `INTERVAL` |

Precedence, loosest first: `OR`, `AND`, `NOT`, comparison (including `BETWEEN` and `IS NULL`),
`+ -`, `* / %`, unary minus.

`AND` and `OR` do not promise short-circuit evaluation. A runtime error such as division by zero
fails the query, unless it skips bad rows (section 8). To guard an expression that can fail, use
`CASE`, which does promise an order (section 5.7).

### 5.4 Functions

Aggregates, allowed only in the select list and `HAVING` of a windowed query (section 7):

| Function | Argument | Result |
|---|---|---|
| `COUNT(*)` | none | `LONG`, number of events |
| `COUNT(x)` | any | `LONG`, the number of events where `x` is not null |
| `SUM(x)` | numeric | `LONG` for `INT` and `LONG`, else `DOUBLE` |
| `AVG(x)` | numeric | `DOUBLE` |
| `MIN(x)`, `MAX(x)` | numeric, `STRING`, `TIMESTAMP` | type of `x` |

`SUM`, `AVG`, `MIN` and `MAX` skip null inputs, and are null when every input in the group is null.
`COUNT` is never null: `COUNT(*)` counts events and `COUNT(x)` counts the non-null `x`.

Scalar functions: `ABS(x)` for numeric `x`, and `COALESCE(a, b, ...)`, which returns the first
argument that is not null. `COALESCE` needs at least two arguments of one type (numbers widen to each
other), and is null only if every argument is. More functions are added only when this document is
updated.

### 5.5 Nulls

A column is either nullable or not, and that is part of its stream's schema. A column that is not
nullable behaves exactly as it always did.

- **Propagation.** An arithmetic operation, `ABS`, unary minus or comparison with a null operand
  is null (`1 + NULL` is null, `NULL = NULL` is null, not true). `BETWEEN` is null if any of its
  three parts is.
- **Three-valued logic.** `NOT` of null is null. `false AND null` is false and `true OR null` is
  true, because the answer does not depend on the unknown. Every other combination with a null
  operand is null.
- **`WHERE`, `ON` and `HAVING`.** A row or group is kept only if the condition is true. False and
  null both drop it.
- **`IS NULL` and `IS NOT NULL`** test for a null and are never null themselves.
- **`NULL` takes its type from its neighbour.** In `px = NULL` it is a `DOUBLE`; in
  `COALESCE(venue, NULL)` it is a `STRING`. A `NULL` with nothing to give it a type, such as
  `SELECT NULL`, is rejected (`E113`).
- **Result columns.** An expression is nullable if any operand can be null. `COALESCE` is nullable
  only if all its arguments are, and `IS NULL` never is. `SUM`, `AVG`, `MIN` and `MAX` are nullable
  when their argument is, and `COUNT` never is. `window_start` and `window_end` are never null.
- **Grouping.** All the nulls of a grouping key form one group.
- **Joins.** A null key never matches, not even another null.
- **Event time.** The event-time column cannot be nullable: every row needs a time (`E110`).
- **Division by zero** still fails the query, but a null operand is never divided by: only rows
  where both operands have values are computed.

### 5.6 Column paths and nested records

A record inside a stream's record is flattened into one column per field, named with the path. A
stream made from `Trade(long ts, Venue venue, double price)`, where `Venue` is
`(String name, String country)`, has the columns `ts`, `venue.name`, `venue.country` and `price`.

A column reference is a path of one or more names: `price`, `venue.name`, `t.venue.name`.

1. If there are several names and the first is the alias of a stream in the query, the rest is a
   column of that stream. The alias wins over a record of the same name: write `t.venue.name`, or
   quote the whole column name, to reach the record.
2. Otherwise the whole path is a column, looked up in every stream of the query.

- **Quoting.** A quoted name is one name, dots included, so `"venue.name"` and `venue.name` are the
  same column.
- **A record is not a value.** `SELECT venue`, `venue = ...`, `GROUP BY venue` and `COUNT(venue)` are
  rejected with `E114`. Use its fields.
- **`venue.*`** in a select list, or `t.venue.*`, stands for every column under that record, in
  schema order, including those of records inside it. It takes no alias, and can be mixed with other
  items. In a windowed query every column it lists must be a grouping key. It is for records only:
  `t.*`, where `t` is a stream, is `E102`.
- **Nulls.** If the record is null, all of its columns are.

### 5.7 CASE

```sql
CASE WHEN qty >= 100 THEN 'large' WHEN qty >= 10 THEN 'medium' ELSE 'small' END
CASE side WHEN 'B' THEN qty WHEN 'S' THEN -qty END
```

The result is that of the first `WHEN` that applies, else the `ELSE` result, else null.

- In the first form each `WHEN` is a `BOOLEAN` condition, and it applies if it is true; false and
  null do not. In the second, each `WHEN` is a value, and it applies if the operand `=` it. So
  `WHEN NULL` never applies: write `CASE WHEN x IS NULL THEN ...`.
- **Order is promised.** Conditions are computed in order up to the first that applies, and only the
  chosen result is computed. `CASE WHEN qty = 0 THEN 0 ELSE price / qty END` never divides by zero.
  Aggregates inside a `CASE` are the exception: they are computed for the whole group beforehand.
- **Type.** All results must have one type, numbers widening to each other. A bare `NULL` takes the
  type of the others, and one of them must have a type (`E113`).
- **Nulls.** The result is nullable if any result is, or if there is no `ELSE`.

`CASE` can be used wherever an expression can, including inside an aggregate:
`SUM(CASE WHEN side = 'B' THEN qty ELSE 0 END)` adds up only some rows of each group.

## 6. Time and results

### 6.1 Event time of results

- **Unwindowed query (no `GROUP BY` window):** each output row has the event time of the input row
  that produced it. For a join, it is the later of the two.
- **Windowed query:** each output row stands for one window and has a validity interval
  `[window_start, window_end)`. Its event time is `window_start`.

### 6.2 Window columns

In a windowed query, `window_start` and `window_end` are available as `TIMESTAMP` columns in the
select list and in `HAVING`. They are not available in `WHERE`, because windows are assigned after filtering.

`HAVING` filters finished groups, as `WHERE` filters rows before they are grouped:

```sql
SELECT symbol, SUM(qty) AS volume FROM trades GROUP BY symbol, TUMBLE(1m) HAVING COUNT(*) >= 10
```

It can use the grouping keys, any aggregate (selected or not), `window_start` and `window_end`. It
cannot use the names given with `AS`: repeat the expression. The select list is not computed for a
group that `HAVING` drops, so `HAVING SUM(qty) <> 0` makes it safe to divide by `SUM(qty)` there.

### 6.3 When results are emitted

- **Unwindowed:** immediately.
- **Windowed:** when the stream has promised that all events before `window_end` have arrived
  (for a session window, before `window_end`, the last event plus the gap). The promise is a
  watermark; see the engine design. A window that never receives such a promise is never
  emitted. A window with no events is never emitted.
- **Order:** output rows are in non-decreasing event-time order. Within one event time, order is
  unspecified.

### 6.4 Late events

Watermarks come from the stream's **ingest settings**, which are given when the stream is
registered and are not part of the SQL text:

- **Slack:** a duration, default zero. For each table reference the ingest stage tracks the highest
  event time seen, in the column the query chose, and issues a watermark at that time minus the
  slack. A larger slack tolerates more out-of-order data and delays results by the same amount.
- **Late-event policy:** what to do with a late event: drop it and count it (the default), send it
  to a side output, or fail the query.

An event that arrives after a watermark has already passed its time is **late**. Late events are
not part of any result.

The settings belong to the stream, but they apply to whichever column a query uses. Watermarks
depend on that column, so two queries that read one stream through different columns have
independent watermarks.

### 6.5 Windows

| Window | Definition |
|---|---|
| `TUMBLE(size)` | Fixed, non-overlapping windows `[k*size, (k+1)*size)`. |
| `HOP(size, slide)` | Windows `[k*slide, k*slide + size)`. `slide` must be at most `size`. An event belongs to every window containing it. |
| `SESSION(gap)` | A window starts at an event and ends at the last event plus `gap`. An event within `gap` of the current window's last event extends it. |

Windows are aligned to time zero. Window sizes, slides, and gaps must be positive.

Grouping keys partition the stream, and windows are computed per key. A `SESSION` window is
tracked separately for each key combination.

### 6.6 Joins

`a JOIN b ON cond WITHIN d` pairs an event from `a` and an event from `b` when `cond` is true and
the absolute difference of their event times is at most `d`. The output row's event time is the
later of the two. There is one `WITHIN` bound, symmetric around the left event. The join is an
inner join; there are no outer joins in v0. A row whose join key is null matches nothing.

## 7. Static rules

A query is accepted only if all of these hold. Each failure has an error code (section 8).

1. Every stream, column, and alias name resolves, and column references are unambiguous. In a join,
   a column that exists in both streams must be qualified.
2. Every expression type-checks.
3. `WHERE` is `BOOLEAN`, contains no aggregate, and does not use `window_start` or `window_end`.
4. If the select list contains an aggregate, the query has a window.
5. `HAVING` is `BOOLEAN` and follows a `GROUP BY` with a window.
6. In a windowed query, every select item, and `HAVING`, is either an aggregate expression, a `window_start` or
   `window_end` reference, or an expression built only from these and the grouping keys.
7. A join has a `WITHIN` bound, and the `ON` condition is `BOOLEAN` and uses columns of both sides.
8. A query without a join has exactly one stream in `FROM`.
9. Every table reference has an event-time column: the one in `USE TIMESTAMP`, or else the stream's
   default. The column exists and has type `LONG` or `INT`.
10. When the same stream appears twice in one `FROM`, the two references have different aliases.
11. All streams in one query have the same tick unit.
12. Output column names are unique, after `AS` aliases are applied. An unaliased expression gets the
   generated name `col<N>`, where `N` is its position in the output starting at 1; a bare column reference keeps
   its own name, without the alias: `t.venue.name` is named `venue.name`.

## 8. Errors

Errors are reported before the query starts, except runtime errors.

| Code | Condition |
|---|---|
| `E001` | Syntax error. The message gives the line, column, and the token found. |
| `E101` | Unknown stream. |
| `E102` | Unknown or ambiguous column. |
| `E103` | Aggregate or `HAVING` used without a window, or `WHERE` contains an aggregate. |
| `E104` | Join without a `WITHIN` bound. |
| `E105` | Type mismatch, such as comparing a `STRING` to a `DOUBLE`. |
| `E106` | Select item or `HAVING` not computable from the grouping keys. |
| `E107` | Invalid window parameter or duration: zero, `slide > size`, or not a whole number of ticks. |
| `E108` | Duplicate output column name. |
| `E109` | No event-time column: the stream has no default and the query has no `USE TIMESTAMP`. |
| `E110` | Invalid event-time column: it does not exist, is not `LONG` or `INT`, or is nullable. |
| `E111` | The same alias is used for two table references in one query. |
| `E112` | The streams in one query have different tick units. |
| `E113` | A `NULL` has no type here, such as `SELECT NULL` or `COALESCE(NULL, NULL)`. |
| `E114` | A name refers to a nested record, not a column. |
| `E120` | A record given to `onRow(Class, ...)` or `onLateRow(Class, ...)` does not fit the columns: a component without a column, a column without a component, or types that differ. Raised when the handler is registered, not by the query text. |
| `R201` | Runtime error, such as division by zero. The query stops and reports the error, or, with `onBadRow`, skips the row and reports it. Other queries carry on. |

Checkpoint errors come from `Engine.checkpoint` and `Engine.restore` (see section 7 of the
[user guide](guide.md)), not from queries. They are reported by `CheckpointException`.

| Code | Condition |
|---|---|
| `C301` | The checkpoint does not match this engine: a stream, a setting or a query differs. The message shows the first difference. |
| `C302` | The data is not a checkpoint, is damaged, or was written in a format this version cannot read. |
| `C303` | A value cannot be saved because its class is not one a checkpoint supports. The message names the column. |
| `C304` | The engine already received data or was already restored, so it cannot be restored. |

## 9. Not in v0

Subqueries, `ORDER BY`, `LIMIT`, `UNION`, `DISTINCT`, outer joins, joins of more than two
streams, `CAST`, `IN`, `LIKE`, user-defined functions, DDL and DML (`CREATE`,
`INSERT`), retractions or updating results, and exponent number literals. Stream registration
(schema, tick unit, default event-time column, ingest settings) is done through the Java API, not
SQL.

## 10. Points I want you to review

These are the choices I made without being sure. Disagree with any of them and I will change the
document.

1. **Window functions take no time argument.** `TUMBLE(10s)` uses the table reference's event-time
   column (from `USE TIMESTAMP` or the default) implicitly. Other dialects pass the column
   explicitly. Implicit is shorter and each table reference has only one event-time column, but
   explicit reads more clearly.
2. **Windowed results are emitted once, when the window closes.** No early or updated results.
3. **Nulls are opt-in per column.** A column is nullable only if its schema says so, with SQL's
   three-valued logic where it is. The alternative is making every column nullable, which would cost
   a validity bitmap everywhere and change the type of every result. See [nulls.md](nulls.md).
4. **Result event time is `window_start`.** The alternative is `window_end`, which is when the
   result becomes known. I chose `window_start` so a result row's validity interval matches the
   `Validity` model directly.
5. **`WITHIN` is the only join time bound,** and is symmetric. Asymmetric bounds (for example "quote
   within 5 seconds before the trade") are not expressible.
6. **Aggregate over `INT` returns `LONG` for `SUM`.** Prevents silent overflow, at the cost of an
   unexpected type.
7. **Division of integers truncates.** Matches Java and most SQL dialects, but surprises some users.
8. **Runtime errors stop the whole query by default,** though not the engine's other queries. A
   single bad row, such as division by zero, ends the query unless `onBadRow` says where bad rows
   go. Skipping them silently is not offered, because results would be wrong without a sign.
9. **`window_start` and `window_end` are not usable in `WHERE`.** They only exist after windowing.
10. **Grouping keys without a window** (`GROUP BY symbol`) are rejected in v0 rather than meaning
    "running aggregate", because that would need updating results.
11. **`USE TIMESTAMP` is per table reference.** It lets two queries read one stream by different
    columns, but watermarks, ordering, and the copy of the time columns are then per query, not per
    stream.
12. **The tick unit and the ingest settings belong to the stream, not to the column.** Columns on
    one stream cannot use different units, and slack cannot differ by column.
