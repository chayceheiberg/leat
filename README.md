<p align="center">
  <img src="assets/logo.svg" alt="Leat logo" width="128" height="128">
</p>

# Leat

A temporal, columnar stream processing library for Java, based on the design of
the [Trill paper](https://www.vldb.org/pvldb/vol8/p401-chandramouli.pdf).

> **Status:** early development, not yet released. Everything below works and is tested, but the
> API may still change and nothing is published to Maven Central yet.

A *leat* is a channel that carries water to where it does work. Leat does the
same for streams of events.

## What it does

- **SQL over streams.** Filters, projections, tumbling / hopping / session windows with `COUNT`,
  `SUM`, `AVG`, `MIN`, `MAX`, and temporal joins. The language is specified in
  [docs/language.md](docs/language.md).
- **Event time, not arrival time.** Rows carry their own timestamps. A reorder buffer with a
  configurable slack puts slightly out-of-order input in order, and watermarks tell windows when
  they are complete. Late rows are dropped, rejected, or sent to a side output.
- **Columnar batches.** Rows move through the pipeline in pooled, typed column arrays with
  bit-vector filtering, instead of one object per event.
- **A library, not a server.** Register streams, compile queries, push data, read results, all in
  your own process.

## Example

```java
Schema trades = Schema.builder()
        .addLong("ts").addObject("symbol", String.class).addDouble("price").addInt("qty").build();

Engine engine = new Engine().register(
        StreamDef.of("trades", trades, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));

CompiledQuery query = engine.query("""
        SELECT symbol, COUNT(*) AS n, SUM(qty) AS volume, AVG(price) AS avg_price, window_start
        FROM trades
        GROUP BY symbol, TUMBLE(1s)
        """);
query.output((Receiver) batch -> {
    // read columns by index: query.outputSchema().indexOf("n"), ...
    batch.release(); // whoever receives a batch releases it
});

RowWriter rows = engine.rows("trades");
rows.setLong("ts", 100).setObject("symbol", "ACME").setDouble("price", 10.0).setInt("qty", 5).append();
rows.setLong("ts", 400).setObject("symbol", "ACME").setDouble("price", 12.0).setInt("qty", 3).append();
rows.setLong("ts", 1200).setObject("symbol", "ACME").setDouble("price", 11.0).setInt("qty", 2).append();
rows.flush();

engine.close(); // ends the stream: open windows are emitted
```

This produces `ACME [0) n=2 volume=8 avg=11.0` and `ACME [1000) n=1 volume=2 avg=11.0`. The
complete, tested version of this example is
[QuickstartTest](src/test/java/dev/leat/QuickstartTest.java). The [user guide](docs/guide.md)
explains each step, joins, late data, and the rules for who releases a batch.

## Documentation

- [User guide](docs/guide.md): how to use the library
- [Query language](docs/language.md): the SQL dialect, types, errors, and open design questions

## Not yet

Outer joins, joins of more than two streams, `HAVING`, `ORDER BY`, nulls, and running aggregates
without a window are outside the first version (see section 9 of the language document).

## Build

Requires JDK 21. The Gradle wrapper downloads Gradle itself.

```
./gradlew build      # macOS / Linux
gradlew.bat build    # Windows
```

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
