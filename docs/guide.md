# Leat user guide

This guide shows how to use Leat as a library: describe a stream, write a query, push events in,
and read results out. For the query language itself (syntax, types, every error code) see
[language.md](language.md). Every example here is checked by
[QuickstartTest](../src/test/java/dev/leat/QuickstartTest.java).

Leat requires JDK 21. It is not published to a package repository yet, so for now build it from
source (`./gradlew build`) and use the jar.

**Contents:**
[1. The idea](#1-the-idea-in-one-minute) ·
[2. Describe a stream](#2-describe-a-stream) ·
[3. Write a query and read results](#3-write-a-query-and-read-results) ·
[4. Push events in](#4-push-events-in) ·
[5. Several queries, joins, self-joins](#5-several-queries-joins-self-joins) ·
[6. Time, slack, and late data](#6-time-slack-and-late-data) ·
[7. Errors](#7-errors) ·
[8. Current limits](#8-current-limits)

New here? The [README](../README.md) has a complete first program to start from.

## 1. The idea in one minute

A **stream** is a sequence of events, and each event has a timestamp *inside the data*. You
register streams with the engine, give it SQL queries over them, and push events in. Results come
out as the data's own time passes, not as the wall clock does. Running the same events through
twice gives the same results, whether they arrive live or from a file.

That has one consequence worth knowing up front. A query cannot know that a window is finished
unless something tells it that no earlier events are still coming. That something is a
**watermark**. Leat makes watermarks for you from a setting called **slack**; section 6 explains it.

## 2. Describe a stream

The easiest way is a Java record. Its components become the columns, in order, with the same names:

```java
record Trade(long ts, String symbol, double price, int qty) {}

Engine engine = new Engine().register(
        StreamDef.of("trades", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
```

`long`, `int`, `double` and `boolean` components become columns of those types, and any other
reference type, such as `String`, becomes an object column of that class. A boxed `Long`,
`Integer`, `Double` or `Boolean` is the same column but able to hold a null (see "Missing values"
below). `short`, `byte`, `char` and `float` have no column type: widen them in the record. A
record can be private; the library reads it by reflection once, when the writer is created.

A component whose type is another record is flattened into columns named with the path:

```java
record Venue(String name, String country) {}
record Trade(long ts, Venue venue, double price) {}   // columns: ts, venue.name, venue.country, price
```

A nested record may be null, and then all of its columns are null, so every column under it is
nullable. Mark the component `@NonNull` to say the record is always present; its columns then keep
their own nullability. Only a component declared as a record is flattened: a `List<Venue>` is one
object column.

Queries read the fields by path, and so do result rows:

```java
engine.query("SELECT venue.name, price FROM trades WHERE venue.country = 'US'")
        .onRow(row -> System.out.println(row.getString("venue.name") + " " + row.getDouble("price")));
```

`SELECT venue.*` lists every field of the record, and `SELECT *` every column of the stream. The
record itself is not a value: `SELECT venue` is an error (`E114`). Where only a single name is
accepted, as in `USE TIMESTAMP "meta.ts"`, write the path in double quotes.

If there is no class to describe the data, build the schema by hand:

```java
Schema trades = Schema.builder()
        .addLong("ts")
        .addObject("symbol", String.class)
        .addDouble("price")
        .addInt("qty")
        .build();
StreamDef.of("trades", trades, TickUnit.MILLISECONDS);
```

- **Column types** are `long`, `int`, `double`, `boolean`, and `object` (a class you name, such as
  `String`). A column cannot hold a null unless you say so (next section).
- **Event time** comes from one `long` or `int` column, which cannot be nullable. `withDefaultTimeColumn("ts")` picks it. A
  query can choose another column with `USE TIMESTAMP`.
- **Tick unit** says what one step of the time column means. Leat cannot tell from a number
  whether it counts milliseconds or seconds, so you must say. It is only used to read duration
  literals: with `MILLISECONDS`, `TUMBLE(1s)` is a window of 1000 ticks. If you declare the wrong
  unit nothing fails; windows are just the wrong size.

### Missing values

Real data has gaps. A column can be declared nullable, and then a row may leave it empty:

```java
record Trade(long ts, String symbol, Double price, int qty) {}   // price may be missing

Engine engine = new Engine().register(
        StreamDef.of("trades", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
engine.query("SELECT symbol, COALESCE(price, 0.0) AS price, price IS NULL AS missing FROM trades")
      .onRow(row -> System.out.println(row.getString("symbol") + " " + row.getDouble("price")
              + " " + row.getBoolean("missing")));

RecordWriter<Trade> writer = engine.writer("trades", Trade.class);
writer.append(new Trade(1000, "ACME", 10.5, 5));
writer.append(new Trade(2000, "ACME", null, 3));    // prints: ACME 0.0 true
```

- **Which columns are nullable.** In a record: a `String`, a boxed `Long`, `Integer`, `Double` or
  `Boolean`, or any other class. A `long`, `int`, `double` or `boolean` is not. To make a `String` or
  a boxed type non-nullable, mark it `@NonNull` (from `dev.leat.batch`). With a schema builder,
  numbers and booleans take a flag, `addDouble("price", true)`, and an object column is nullable
  unless you pass `false`: `addObject("symbol", String.class, false)`.
- **A column that is not nullable rejects null** with an error that names the column, so a null
  cannot reach a query by accident. An unset one is `0`, `false` or `""`; an unset nullable one is
  null.
- **In queries,** a null is "unknown", as in SQL. `price > 10` is unknown when `price` is null, and
  `WHERE` keeps a row only if its condition is true. Test with `IS NULL` and `IS NOT NULL`, and
  fill gaps with `COALESCE`. Aggregates skip nulls, and a key that is null forms its own group. A
  null join key matches nothing. Section 5.5 of the [language reference](language.md) has the
  rules.

## 3. Write a query and read results

```java
CompiledQuery query = engine.query("""
        SELECT symbol, COUNT(*) AS n, SUM(qty) AS volume, AVG(price) AS avg_price, window_start
        FROM trades
        GROUP BY symbol, TUMBLE(1s)
        """);

query.onRow(row -> System.out.println(row.getString("symbol") + " " + row.getLong("n")));
```

Results can also arrive as records, which gives the compiler something to check:

```java
record Summary(String symbol, long n, long volume, double avgPrice, long windowStart) {}

query.onRow(Summary.class, s -> System.out.println(s.symbol() + " " + s.n()));
```

The two ways are equal and can be mixed: `onRow(handler)` reads rows directly, and
`onRow(Class, handler)` builds a record from each row. Use the first for no allocation per result,
for watermarks, or for a query whose columns are not known in advance.

- **How a record matches the columns.** Components are matched to result columns by name, in any
  order. `windowStart` also matches `window_start`; an exact name wins. Every component needs a
  column and every column needs a component, so a renamed or misspelled column is an error and not
  a silent zero. Types must agree: `long` or `Long` for a `LONG` column (also `window_start`,
  timestamps and intervals), `int` or `Integer` for `INT`, `double` or `Double`, `boolean` or
  `Boolean`, and for an object column its class or a superclass (`String` for text).
- **Nulls.** A column that can be null (a nullable input column, or `MIN` of one) needs a boxed
  component such as `Double`, which holds `null`. A primitive is refused.
- **Checked when registered.** A record that does not fit throws `QueryException` with code
  `E120` from `onRow`, listing every difference, before any event is pushed.
- **A record is a copy.** It stays valid after the handler returns, so it can be put in a list or
  sent to another thread. Nested records are not rebuilt yet; a component that is a record is
  refused.
- **Late rows too.** `onLateRow(Reading.class, handler)` takes records of the stream's own type
  (or `onLateRow("alias", Reading.class, handler)` for a join).

Things to know about results:

- **Rows, with typed getters.** Read a column by name or position with the getter for its type:
  `getLong`, `getInt`, `getDouble`, `getBoolean`, `getString`, `getObject`. They are strict, so
  `getLong` on an `INT` column throws `SchemaException`. `row.eventTime()` is the row's event time.
  `query.outputNames()` and `query.outputTypes()` describe the columns.
- **Nulls.** `row.isNull("price")` tells you a nullable column has no value there. `getLong`,
  `getInt`, `getDouble` and `getBoolean` throw `NullPointerException` on a null, so a missing value
  is never read as `0`; `getString` and `getObject` return `null`.
- **A row is valid only inside the callback.** The same `Row` object is reused to avoid allocating
  one per result, and using it afterwards throws `IllegalStateException`. Call `row.copy()` to keep
  one.
- **Watermarks.** To also hear them, pass an object implementing `RowHandler` instead of a lambda
  and override `onWatermark(long time)`: "no later result will have an earlier time than this". A
  windowed query uses it to say a window is final. Most callers ignore it.
- **Window columns.** `window_start` and `window_end` are in the output only if you select them.
- **No batches to manage.** The engine releases its batches itself, even if your handler throws.
  Set `onRow` before you push any data: a query that produces a result with no handler fails with
  "this query produced a result but has no output; call onRow(...) before pushing data".
- **Order.** Results are in non-decreasing event-time order.
- **Each window is emitted once**, when it is complete. There are no early or updated results.

## 4. Push events in

There are three ways. All end up in the same place.

**Records**, if you described the stream with one. This is the shortest:

```java
RecordWriter<Trade> trades = engine.writer("trades", Trade.class);
trades.append(new Trade(100, "ACME", 10.0, 5));
trades.append(new Trade(400, "ACME", 12.0, 3));
```

The record's columns must be the stream's, or `writer` throws `SchemaException` naming both.
`trades.watermark(t)` writes a source watermark. Everything below about batching and delays applies
to record writers too.

**Rows, one at a time**, with a `RowWriter`, which works for any schema:

```java
RowWriter rows = engine.rows("trades");
rows.setLong("ts", 100).setObject("symbol", "ACME").setDouble("price", 10.0).setInt("qty", 5).append();
rows.setLong("ts", 400).setObject("symbol", "ACME").setDouble("price", 12.0).setInt("qty", 3).append();
```

Setters check the column type and throw `SchemaException` on a mismatch. Any column you do not
set is null if the column is nullable (every `String` and boxed column is, unless marked
non-nullable), and otherwise `0` or `false`. `rows.setNull("price")`
sets a nullable column to null. `rows.watermark(t)` adds a watermark row that you, the
source, are promising (section 6).

There is no flush. The writer collects rows into a batch and the engine sends it on when the batch
fills, when you write a watermark, and when you close the engine. Delivery time never changes the
results, which depend only on event time. It does change when you *see* them: on a slow live feed,
a half-full batch can sit for a long time. For that, tell the engine how long a row may wait:

```java
Engine engine = new Engine().maxDelay(Duration.ofMillis(50));
```

The engine then sends any partial batch whose oldest row has waited that long (checked about twice
per delay), using one background daemon thread that `close()` stops. It is off by default, because
it makes the moment of delivery depend on the clock, so two runs may split batches differently. A
failure on that thread, such as a late row under the `FAIL` policy, is thrown from the next `push`
(after its batch is delivered) or from `close()`. A row you are still setting is never sent half built.

**Whole batches (advanced).** If you already hold columnar data you can skip the row writer, at
the price of managing a batch yourself. Most callers should use the writer above:

```java
Batch batch = Batch.create(trades, 1024);
int row = batch.add(EventKind.INTERVAL, 0, 0);
batch.longColumn(0).values()[row] = 100;
batch.objectColumn(1).values()[row] = "ACME";
// ... fill the rest of the row
engine.push("trades", batch);
```

`push` takes the batch, so do not use it afterwards. If several queries read the stream the engine
copies it for all but the last, so each query gets its own.

Use one thread at a time for each stream. The engine's methods are synchronized, so different
threads may add queries or push to different streams, but two threads pushing to one stream would
interleave their data.

When the stream is over, call `engine.close()`. It sends what the writers still hold, emits every
window still open, then a final watermark. Closing twice does nothing.

## 5. Several queries, joins, self-joins

One engine can run many queries over the same streams. Push each batch once; every query reading
that stream gets it.

```java
CompiledQuery perSymbol = engine.query("SELECT symbol, COUNT(*) AS n FROM trades GROUP BY symbol, TUMBLE(10s)");
CompiledQuery bigOnly = engine.query("SELECT symbol, qty FROM trades WHERE qty > 100");
```

A query only sees data pushed after you added it. To end one query early, call
`engine.stop(query)`: it emits what the query still holds and stops feeding it. Do not call
`query.close()` on a query inside an engine, because the engine would keep pushing to it and fail.

A **temporal join** matches rows of two streams that have equal keys and event times within a bound:

```java
CompiledQuery query = engine.query("""
        SELECT t.symbol, t.price, q.bid
        FROM trades AS t JOIN quotes AS q ON t.symbol = q.symbol WITHIN 2ms
        """);
```

The bound is inclusive and symmetric, and the joined row's event time is the later of the two.
Joining a stream with itself works too (`FROM trades AS a JOIN trades AS b ...`); the engine gives
each side its own copy. Inputs are named by alias, which matters for late rows below
(`query.onLateRow("q", handler)`).

## 6. Time, slack, and late data

Rows may arrive a little out of order. Each query's input has a **reorder buffer** that holds rows
until it is safe to release them in time order. How long it waits is the stream's **slack**, in
ticks:

```java
StreamDef.of("quotes", quotes, TickUnit.MILLISECONDS)
        .withDefaultTimeColumn("ts")
        .withIngest(IngestSettings.defaults().withSlack(5).withLatePolicy(LatePolicy.SIDE_OUTPUT));
```

The watermark is the highest event time seen minus the slack. A row older than the watermark is
**late**. With slack 5, once a row at time 13 has arrived, anything before 8 is late, and rows
between 8 and 13 can still arrive in any order. A larger slack tolerates more disorder and delays
results by the same amount. The default is zero, which means the input must already be in order.

What happens to a late row is the stream's **late policy**:

| Policy | Effect |
|---|---|
| `DROP` (default) | The row is discarded and counted. |
| `FAIL` | A `LateEventException` is thrown and the query is stopped (section 8). |
| `SIDE_OUTPUT` | The row goes to a receiver you provide, with the stream's own schema. |

Late rows are never part of a result. With `SIDE_OUTPUT`, set where they go on each query that
reads the stream, before pushing data:

```java
query.onLateRow("q", row -> {   // or query.onLateRow(handler) for a single-stream query
    // late rows have the stream's own columns: ts, symbol, bid
    System.out.println("late: " + row.getLong("ts"));
});
```

It is per query because lateness depends on which column the query uses as event time. A query on a
`SIDE_OUTPUT` stream with no late output fails on its first batch.

**Source watermarks.** If your source knows better than slack does, for example a file that is
sorted or a feed that sends its own heartbeats, it can promise time itself with
`rows.watermark(t)` (or a `WATERMARK` row in a pushed batch). "No later row will be before `t`."
The watermark moves to the larger of that and the slack-based one, and rows below it are late. A
promise of `Long.MAX_VALUE` ends the stream.

## 7. Checkpoints

A checkpoint saves the state of every running query, so that a restarted program can carry on
where it stopped instead of replaying the stream from the start. Leat does not own the event
source, so it cannot rewind it: the program records its position in the source together with each
checkpoint, and replays from that position after a restart.

```java
// Taking a checkpoint, from the thread that feeds the engine:
try (OutputStream out = Files.newOutputStream(path)) {
    engine.checkpoint(out);
}
long position = source.position();     // saved by the program, next to the checkpoint

// After a restart: set the engine up exactly as before, then restore before writing any data.
Engine engine = new Engine().register(trades);
engine.query(sql).onRow(handler);      // the same queries, in the same order
try (InputStream in = Files.newInputStream(path)) {
    engine.restore(in);
}
source.seekTo(position);               // then push from there
```

- **What matches.** The streams (columns, tick unit, default time column, slack, late policy) and
  the queries must be the same, and each query's SQL text must be identical, down to spacing and
  keyword case. Anything else is refused with `C301` and the first difference is shown. The batch
  size may differ.
- **What a restart gives.** Results delivered before the checkpoint are not delivered again.
  Results delivered between the checkpoint and the crash come out again when the stream is
  replayed, so delivery is at least once. Results are deterministic, so a consumer can discard
  repeats.
- **No concurrent feeding.** A checkpoint contains everything written before the call. The position
  recorded next to it is exact only if nothing is written at the same time, so call
  `checkpoint` from the feeding thread or pause the feeders.
- **Cost.** Writes are paused while the state is copied into memory, not while it is written to the
  stream. The pause grows with the number of open windows times keys: on the benchmark machine
  about 1 ms for 1,000 open groups and 40 to 50 ms for 100,000 (see [benchmarks](benchmarks.md)).
- **Not encrypted.** A checkpoint holds the query text and the event values and keys in the state.
  Protect it like the data it summarises.
- **What can be saved.** Text, numbers and booleans, `Instant`, `Duration`, `LocalDate`,
  `LocalDateTime`, `UUID`, `BigDecimal`, `BigInteger`, enums and `byte[]`, in any column. A column
  of another class makes `checkpoint` fail with `C303` if a row holding a value of it is waiting
  for reordering or held by a join. Nested records are flattened into columns, so they are not a problem.
- **Compatibility.** The format can change between releases before 1.0. Restore a checkpoint with
  the version of Leat that wrote it.

The codes are in section 8 of [language.md](language.md). The design is in
[checkpointing.md](checkpointing.md).

## 8. Errors

| Exception | When |
|---|---|
| `SqlSyntaxException` | The text is not valid SQL for the language. Has a code, line, and column. |
| `QueryException` | The query does not fit the registered streams or breaks a static rule (unknown column, mixed grouping, bad types, no event-time column, ...). Has a code such as `E106`. |
| `QueryRuntimeException` | A runtime error while processing, such as dividing by zero (`R201`). |
| `SchemaException` | A batch or setter does not match the schema. |
| `CheckpointException` | A checkpoint could not be written or restored. Has a code, `C301` to `C304`. It is an `IOException`. |
| `IllegalStateException` | Using something after it was closed, or a `SIDE_OUTPUT` stream with no late output. |

The code table is in section 8 of [language.md](language.md).

**When a running query fails.** An error in the data, a late row under `FAIL`, or an exception from
your own `onRow` handler stops that query. It gets no more data, and the windows it still holds are
not emitted, because they would be missing rows. The other queries are not affected and still
receive the whole batch.

The exception is thrown from the `append`, `watermark`, `push` or `close` that sent the data. It
carries a suppressed note naming the query, which shows in the stack trace. If several queries fail
at once, the first exception carries the others as suppressed ones. Do not send the data again: the
other queries already have it.

```java
query.failure().ifPresent(cause -> System.err.println("stopped: " + cause));
```

**Skipping bad rows.** For a query that should keep running through bad data, say where bad rows go:

```java
engine.query("SELECT symbol, price / qty AS unit_price FROM trades")
        .onRow(row -> System.out.println(row.getString("symbol") + " " + row.getDouble("unit_price")))
        .onBadRow(bad -> System.err.println("skipped " + bad.values() + ": " + bad.error().getMessage()));
```

A row that an expression fails on, here one with `qty` zero, is then skipped and handed over once as
a `BadRow`: its event time, its values by column name, and the error. It is a copy, so it can be
kept.

- **A skipped row counts for nothing.** It is in no result and no aggregate, not even `COUNT(*)`.
- **Groups can be bad too.** In a windowed query the select list is computed from finished groups. If
  that fails, as in `SUM(a) / SUM(b)` with a zero sum, the group's result is skipped, and the
  `BadRow` holds its keys, `window_start` and `window_end`, and any aggregate that is a result column
  by itself.
- **Only errors in the data are skipped.** Late rows follow the late policy, and an exception from a
  handler, this one included, still stops the query.
- **It is per query.** A row that is bad for one query may be fine for another. After restoring a
  checkpoint, attach the handler again, as for `onRow`.

To carry on after an exception your handler can throw, catch it inside the handler. A failed query
is left out of later checkpoints, like one ended with `engine.stop(query)`.

## 9. Current limits

- A windowed query needs a window: `GROUP BY symbol` alone is rejected.
- Joins are inner, between two streams, on equality of keys with identical column types, plus a
  `WITHIN` bound. A filter on one side of a join runs after the join.
- Group and join keys are held as boxed lists, so very high-cardinality keys cost more than
  they should.
- No outer joins, `HAVING`, `ORDER BY`, `DISTINCT`, subqueries, or `CASE`. Section 9 of
  [language.md](language.md) has the full list.
- The API is not yet stable.

### Which parts are the API

Most programs use `Engine`, `StreamDef`, `Row` (or their own records) and `Schema`, with `IngestSettings` and `LatePolicy`
for late data. Those are the supported API. Raw batches (`Batch`, `Receiver`, `Engine.push`) are
public for advanced use but may change before 1.0. Everything under `dev.leat.internal` is not
exported from the Java module and is not part of the API. Code on the classpath can still reach it,
so do not rely on it.
