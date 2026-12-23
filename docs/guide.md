# Leat user guide

This guide shows how to use Leat as a library: describe a stream, write a query, push events in,
and read results out. For the query language itself (syntax, types, every error code) see
[language.md](language.md). Every example here is checked by
[QuickstartTest](../src/test/java/dev/leat/QuickstartTest.java).

Leat requires JDK 21. It is not published to a package repository yet, so for now build it from
source (`./gradlew build`) and use the jar.

## 1. The idea in one minute

A **stream** is a sequence of events, and each event has a timestamp *inside the data*. You
register streams with the engine, give it SQL queries over them, and push events in. Results come
out as the data's own time passes, not as the wall clock does. Running the same events through
twice gives the same results, whether they arrive live or from a file.

That has one consequence worth knowing up front. A query cannot know that a window is finished
unless something tells it that no earlier events are still coming. That something is a
**watermark**. Leat makes watermarks for you from a setting called **slack**; section 6 explains it.

## 2. Describe a stream

```java
Schema trades = Schema.builder()
        .addLong("ts")
        .addObject("symbol", String.class)
        .addDouble("price")
        .addInt("qty")
        .build();

Engine engine = new Engine().register(
        StreamDef.of("trades", trades, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
```

- **Column types** are `long`, `int`, `double`, `boolean`, and `object` (a class you name, such as
  `String`). There are no nulls: an unset value is `0`, `false`, or `null` for objects in the
  Java API, and the query language has no null at all.
- **Event time** comes from one `long` or `int` column. `withDefaultTimeColumn("ts")` picks it. A
  query can choose another column with `USE TIMESTAMP`.
- **Tick unit** says what one step of the time column means. Leat cannot tell from a number
  whether it counts milliseconds or seconds, so you must say. It is only used to read duration
  literals: with `MILLISECONDS`, `TUMBLE(1s)` is a window of 1000 ticks. If you declare the wrong
  unit nothing fails; windows are just the wrong size.

## 3. Write a query and read results

```java
CompiledQuery query = engine.query("""
        SELECT symbol, COUNT(*) AS n, SUM(qty) AS volume, AVG(price) AS avg_price, window_start
        FROM trades
        GROUP BY symbol, TUMBLE(1s)
        """);

query.output((Receiver) batch -> {
    int symbol = query.outputSchema().indexOf("symbol");
    int n = query.outputSchema().indexOf("n");
    for (int row = 0; row < batch.count(); row++) {
        if (batch.kind(row) == EventKind.WATERMARK) {
            continue;
        }
        System.out.println(batch.objectColumn(symbol).values()[row] + " " + batch.longColumn(n).values()[row]);
    }
    batch.release();
});
```

Things to know about results:

- **Batches, not rows.** Results arrive in batches, in columnar form. Read a column with the typed
  accessor for its type (`longColumn`, `doubleColumn`, `objectColumn`, ...) and index it by row.
  `query.outputSchema()` and `query.outputNames()` describe the columns; `query.outputTypes()`
  gives the query-language types.
- **Watermark rows.** Batches can contain rows of kind `WATERMARK`, which carry no data. They say
  "no later result will have an earlier time than this". Skip them unless you want the promise.
- **Filtered rows.** A row whose `filtered()` bit is set has been removed by a filter and must be
  skipped. A row is live when `batch.isLive(row)` is true.
- **Window columns.** `window_start` and `window_end` are in the output only if you select them.
- **Release the batch.** Whoever receives a batch is responsible for calling `batch.release()`,
  which returns it to a pool for reuse. Do not touch a batch after releasing it. Set `output`
  before you push any data.
- **Order.** Results are in non-decreasing event-time order.
- **Each window is emitted once**, when it is complete. There are no early or updated results.

## 4. Push events in

There are two ways. Both end up in the same place.

**Rows, one at a time**, with a `RowWriter`:

```java
RowWriter rows = engine.rows("trades");
rows.setLong("ts", 100).setObject("symbol", "ACME").setDouble("price", 10.0).setInt("qty", 5).append();
rows.setLong("ts", 400).setObject("symbol", "ACME").setDouble("price", 12.0).setInt("qty", 3).append();
```

Setters check the column type and throw `SchemaException` on a mismatch. Any column you do not
set is `0`, `false`, or `null` for that row. `rows.watermark(t)` adds a watermark row that you, the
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
or from `close()`. A row you are still setting is never sent half built.

**Whole batches**, which is faster when you already have columnar data:

```java
Batch batch = Batch.create(trades, 1024);
int row = batch.add(EventKind.INTERVAL, 0, 0);
batch.longColumn(0).values()[row] = 100;
batch.objectColumn(1).values()[row] = "ACME";
// ... fill the rest of the row
engine.push("trades", batch);
```

`push` takes the batch. Do not use it afterwards. If several queries read the stream the engine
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
(`query.lateOutput("q", receiver)`).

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
| `FAIL` | A `LateEventException` is thrown. |
| `SIDE_OUTPUT` | The row goes to a receiver you provide, with the stream's own schema. |

Late rows are never part of a result. With `SIDE_OUTPUT`, set where they go on each query that
reads the stream, before pushing data:

```java
query.lateOutput("q", (Receiver) batch -> {   // or query.lateOutput(receiver) for one input
    // late rows have the stream's schema: ts, symbol, bid
    batch.release();
});
```

It is per query because lateness depends on which column the query uses as event time. A query on a
`SIDE_OUTPUT` stream with no late output fails on its first batch.

**Source watermarks.** If your source knows better than slack does, for example a file that is
sorted or a feed that sends its own heartbeats, it can promise time itself with
`rows.watermark(t)` (or a `WATERMARK` row in a pushed batch). "No later row will be before `t`."
The watermark moves to the larger of that and the slack-based one, and rows below it are late. A
promise of `Long.MAX_VALUE` ends the stream.

## 7. Errors

| Exception | When |
|---|---|
| `SqlSyntaxException` | The text is not valid SQL for the language. Has a code, line, and column. |
| `QueryException` | The query does not fit the registered streams or breaks a static rule (unknown column, mixed grouping, bad types, no event-time column, ...). Has a code such as `E106`. |
| `QueryRuntimeException` | A runtime error while processing, such as dividing by zero (`R201`). |
| `SchemaException` | A batch or setter does not match the schema. |
| `IllegalStateException` | Using something after it was closed, or a `SIDE_OUTPUT` stream with no late output. |

The code table is in section 8 of [language.md](language.md).

## 8. Current limits

- A windowed query needs a window: `GROUP BY symbol` alone is rejected.
- Joins are inner, between two streams, on equality of keys with identical column types, plus a
  `WITHIN` bound. A filter on one side of a join runs after the join.
- Group and join keys are held as boxed lists, so very high-cardinality keys cost more than
  they should.
- No nulls, outer joins, `HAVING`, `ORDER BY`, `DISTINCT`, subqueries, or `CASE`. Section 9 of
  [language.md](language.md) has the full list.
- The API is not yet stable.
