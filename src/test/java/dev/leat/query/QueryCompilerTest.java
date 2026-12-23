/*
 * Copyright 2026 The Leat Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.leat.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.ingest.Ingest;
import dev.leat.ingest.IngestSettings;
import dev.leat.operator.HoppingAggregate;
import dev.leat.operator.Receiver;
import dev.leat.operator.SessionAggregate;
import dev.leat.operator.TumblingAggregate;
import dev.leat.sql.SqlSyntaxException;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class QueryCompilerTest {

    private static final Schema TRADES = Schema.builder()
            .addLong("ts").addObject("symbol", String.class).addInt("qty").addDouble("price").addLong("alt").build();
    private static final long END = Validity.FOREVER;

    /** Collects result rows as "v1|v2|..." for events and "W t" for watermarks. */
    private static final class Rows implements Receiver {
        final List<String> rows = new ArrayList<>();

        @Override
        public void onBatch(Batch b) {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.WATERMARK) {
                    rows.add("W" + b.syncTimes()[r]);
                } else if (!b.filtered().get(r)) {
                    rows.add(text(b, r));
                }
            }
            b.release();
        }

        List<String> data() {
            return rows.stream().filter(r -> !r.startsWith("W")).toList();
        }
    }

    static String text(Batch b, int r) {
        StringBuilder sb = new StringBuilder();
        for (int c = 0; c < b.schema().size(); c++) {
            if (c > 0) {
                sb.append('|');
            }
            sb.append(switch (b.schema().type(c)) {
                case LONG -> b.longColumn(c).values()[r];
                case INT -> b.intColumn(c).values()[r];
                case DOUBLE -> b.doubleColumn(c).values()[r];
                case BOOLEAN -> b.booleanColumn(c).values()[r];
                case OBJECT -> b.objectColumn(c).values()[r];
            });
        }
        return sb.toString();
    }

    private static StreamDef trades(TickUnit unit) {
        return StreamDef.of("trades", TRADES, unit).withDefaultTimeColumn("ts");
    }

    private static Catalog catalog() {
        return new Catalog().register(trades(TickUnit.MILLISECONDS));
    }

    private static CompiledQuery compile(String sql, Rows out) {
        CompiledQuery q = QueryCompiler.compile(sql, catalog());
        q.output(out);
        return q;
    }

    /** Raw rows as {ts, symbol, qty, price} with an optional fifth value for the alt column. */
    private static Batch raw(Object[]... rows) {
        Batch b = Batch.create(TRADES, Math.max(rows.length, 1));
        for (Object[] row : rows) {
            int i = b.add(EventKind.INTERVAL, 0, 0);
            b.longColumn(0).values()[i] = ((Number) row[0]).longValue();
            b.objectColumn(1).values()[i] = row[1];
            b.intColumn(2).values()[i] = ((Number) row[2]).intValue();
            b.doubleColumn(3).values()[i] = ((Number) row[3]).doubleValue();
            b.longColumn(4).values()[i] = row.length > 4 ? ((Number) row[4]).longValue() : 0;
        }
        return b;
    }

    private static Object[] row(long ts, String symbol, int qty, double price) {
        return new Object[] {ts, symbol, qty, price};
    }

    private static String errorCode(String sql) {
        return errorCode(sql, QueryCompilerTest::catalog);
    }

    private static String errorCode(String sql, Supplier<Catalog> catalog) {
        Throwable t = assertThrows(RuntimeException.class, () -> QueryCompiler.compile(sql, catalog.get()));
        if (t instanceof QueryException e) {
            return e.code();
        }
        if (t instanceof SqlSyntaxException e) {
            return e.code();
        }
        throw new AssertionError("unexpected " + t);
    }

    // ---- filter and project ----

    @Test
    void filterAndProject() {
        Rows out = new Rows();
        CompiledQuery q = compile("SELECT symbol, price * qty AS value FROM trades WHERE qty > 100", out);
        q.input().onBatch(raw(row(1, "A", 50, 2.0), row(2, "B", 150, 2.0), row(3, "A", 200, 0.5)));
        q.close();
        // Rows at 1 and 2 are released first with the watermark 3; the row at 3 comes out at close.
        assertEquals(List.of("B|300.0", "W3", "A|100.0", "W" + END), out.rows);
        assertEquals(List.of("symbol", "value"), q.outputNames());
        assertEquals(List.of(SqlType.STRING, SqlType.DOUBLE), q.outputTypes());
    }

    @Test
    void resultRowsKeepTheEventTime() {
        List<long[]> times = new ArrayList<>();
        CompiledQuery q = QueryCompiler.compile("SELECT symbol FROM trades", catalog());
        q.output(b -> {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.INTERVAL) {
                    times.add(new long[] {b.syncTimes()[r], b.otherTimes()[r]});
                }
            }
            b.release();
        });
        q.input().onBatch(raw(row(7, "A", 1, 1.0), row(9, "B", 1, 1.0)));
        q.close();
        assertEquals(List.of(7L, 8L), List.of(times.get(0)[0], times.get(0)[1]));
        assertEquals(2, times.size());
    }

    @Test
    void selectStarKeepsEveryColumn() {
        Rows out = new Rows();
        CompiledQuery q = compile("SELECT * FROM trades", out);
        q.input().onBatch(raw(new Object[] {1, "A", 5, 1.5, 9}));
        q.close();
        assertEquals("1|A|5|1.5|9", out.data().get(0));
        assertEquals(TRADES, q.outputSchema());
        assertEquals(5, q.outputNames().size());
    }

    @Test
    void operatorsAndFunctions() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT qty % 3 AS m, ABS(0 - qty) AS a, -price AS neg, qty / 2 AS half, price / 2 AS dhalf, "
                        + "qty BETWEEN 2 AND 4 AS inside, NOT (symbol = 'B') AS notb, symbol < 'x' AS lt "
                        + "FROM trades",
                out);
        q.input().onBatch(raw(row(1, "A", 7, 5.0)));
        q.close();
        assertEquals("1|7|-5.0|3|2.5|false|true|true", out.data().get(0));
        assertEquals(List.of(SqlType.INT, SqlType.INT, SqlType.DOUBLE, SqlType.INT, SqlType.DOUBLE,
                SqlType.BOOLEAN, SqlType.BOOLEAN, SqlType.BOOLEAN), q.outputTypes());
    }

    @Test
    void integerDivisionTruncatesTowardZero() {
        Rows out = new Rows();
        CompiledQuery q = compile("SELECT (0 - qty) / 2 AS h, alt / 2 AS l FROM trades", out);
        q.input().onBatch(raw(new Object[] {1, "A", 7, 1.0, -9}));
        q.close();
        assertEquals("-3|-4", out.data().get(0));
    }

    @Test
    void booleanLogicAndComparisonsInWhere() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT symbol FROM trades WHERE (qty >= 2 AND qty <> 3) OR symbol = 'Z'", out);
        q.input().onBatch(raw(row(1, "A", 1, 1.0), row(2, "B", 2, 1.0), row(3, "C", 3, 1.0),
                row(4, "D", 4, 1.0), row(5, "Z", 0, 1.0)));
        q.close();
        assertEquals(List.of("B", "D", "Z"), out.data());
    }

    @Test
    void divisionByZeroFailsTheQuery() {
        CompiledQuery q = compile("SELECT qty / (qty - 5) AS x FROM trades", new Rows());
        QueryRuntimeException e = assertThrows(QueryRuntimeException.class, // The row at 1 is released once the watermark reaches 2, which is when it is evaluated.
                () -> q.input().onBatch(raw(row(1, "A", 5, 1.0), row(2, "A", 5, 1.0))));
        assertTrue(e.getMessage().startsWith("R201"));
    }

    @Test
    void moduloByZeroFailsTheQuery() {
        CompiledQuery q = compile("SELECT qty % (qty - 5) AS x FROM trades", new Rows());
        QueryRuntimeException e = assertThrows(QueryRuntimeException.class,
                () -> q.input().onBatch(raw(row(1, "A", 5, 1.0), row(2, "A", 5, 1.0))));
        assertTrue(e.getMessage().contains("modulo"));
    }

    // ---- windows ----

    @Test
    void tumblingWindowSpecExample() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT symbol, COUNT(*) AS n, window_start, window_end FROM trades GROUP BY symbol, TUMBLE(10ms)", out);
        q.input().onBatch(raw(row(1, "A", 1, 1.0), row(3, "A", 1, 1.0), row(4, "B", 1, 1.0), row(11, "A", 1, 1.0)));
        q.close();
        assertEquals(List.of("A|2|0|10", "B|1|0|10", "W10", "A|1|10|20", "W" + END), out.rows);
        assertEquals(List.of(SqlType.STRING, SqlType.LONG, SqlType.TIMESTAMP, SqlType.TIMESTAMP), q.outputTypes());
    }

    @Test
    void durationsUseTheStreamsTickUnit() {
        Rows out = new Rows();
        Catalog seconds = new Catalog().register(trades(TickUnit.SECONDS));
        CompiledQuery q = QueryCompiler.compile(
                "SELECT COUNT(*) AS n, window_start FROM trades GROUP BY TUMBLE(10s)", seconds);
        q.output(out);
        q.input().onBatch(raw(row(1, "A", 1, 1.0), row(9, "A", 1, 1.0), row(10, "A", 1, 1.0)));
        q.close();
        assertEquals(List.of("2|0", "1|10"), out.data());
    }

    @Test
    void expressionsOverAggregatesAndWindowColumns() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT symbol, SUM(price * qty) AS total, AVG(price) AS p, MAX(ts) AS last_ts, "
                        + "COUNT(*) * 2 AS twice, window_end - window_start AS width "
                        + "FROM trades GROUP BY symbol, TUMBLE(10ms)", out);
        q.input().onBatch(raw(row(1, "A", 2, 1.5), row(3, "A", 4, 2.5)));
        q.close();
        assertEquals(List.of("A|13.0|2.0|3|4|10"), out.data());
        assertEquals(List.of(SqlType.STRING, SqlType.DOUBLE, SqlType.DOUBLE, SqlType.LONG, SqlType.LONG,
                SqlType.INTERVAL), q.outputTypes());
    }

    @Test
    void sameAggregateWrittenTwiceIsComputedOnce() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT COUNT(*) AS a, count(*) + 1 AS b FROM trades GROUP BY TUMBLE(10ms)", out);
        q.input().onBatch(raw(row(1, "A", 1, 1.0), row(2, "A", 1, 1.0)));
        q.close();
        assertEquals(List.of("2|3"), out.data());
    }

    @Test
    void groupingByAnExpression() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT qty / 100 AS bucket, COUNT(*) AS n FROM trades GROUP BY qty / 100, TUMBLE(10ms)", out);
        q.input().onBatch(raw(row(1, "A", 50, 1.0), row(2, "A", 150, 1.0), row(3, "A", 80, 1.0)));
        q.close();
        assertEquals(List.of("0|2", "1|1"), out.data());
    }

    @Test
    void whereRunsBeforeTheWindow() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT COUNT(*) AS n FROM trades WHERE qty > 1 GROUP BY TUMBLE(10ms)", out);
        q.input().onBatch(raw(row(1, "A", 1, 1.0), row(2, "A", 2, 1.0), row(3, "A", 3, 1.0)));
        q.close();
        assertEquals(List.of("2"), out.data());
    }

    @Test
    void stringMinMaxAndTimestampColumnChoice() {
        Rows out = new Rows();
        CompiledQuery q = compile(
                "SELECT MIN(symbol) AS lo, MAX(symbol) AS hi, COUNT(*) AS n FROM trades USE TIMESTAMP alt "
                        + "GROUP BY TUMBLE(10ms)", out);
        q.input().onBatch(raw(new Object[] {500, "B", 1, 1.0, 1}, new Object[] {400, "A", 1, 1.0, 2},
                new Object[] {300, "C", 1, 1.0, 15}));
        q.close();
        // Windows come from alt (1, 2 and 15), not ts.
        assertEquals(List.of("A|B|2", "C|C|1"), out.data());
    }

    @Test
    void hoppingAndSessionWindows() {
        Rows hop = new Rows();
        CompiledQuery h = compile("SELECT COUNT(*) AS n, window_start FROM trades GROUP BY HOP(10ms, 5ms)", hop);
        h.input().onBatch(raw(row(6, "A", 1, 1.0), row(8, "A", 1, 1.0), row(12, "A", 1, 1.0)));
        h.close();
        assertEquals(List.of("2|0", "3|5", "1|10"), hop.data());

        Rows session = new Rows();
        CompiledQuery s = compile(
                "SELECT symbol, COUNT(*) AS n, window_start, window_end FROM trades GROUP BY symbol, SESSION(5ms)", session);
        s.input().onBatch(raw(row(1, "A", 1, 1.0), row(3, "A", 1, 1.0), row(4, "A", 1, 1.0),
                row(20, "A", 1, 1.0), row(22, "A", 1, 1.0)));
        s.close();
        assertEquals(List.of("A|3|1|9", "A|2|20|27"), session.data());
    }

    // ---- SQL gives the same results as the hand-built pipeline ----

    private interface Pipeline {
        Receiver build(Receiver sink);
    }

    private static List<String> run(Pipeline pipeline, IngestSettings settings, long seed) {
        Rows out = new Rows();
        Ingest ingest = new Ingest(TRADES, "ts", settings);
        ingest.connect(pipeline.build(out));
        feed(ingest, seed, settings.slack());
        ingest.close();
        return out.rows;
    }

    private static void feed(Ingest ingest, long seed, long slack) {
        Random rnd = new Random(seed);
        List<long[]> events = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            long t = i / 2;
            events.add(new long[] {t, rnd.nextInt(3), 1 + rnd.nextInt(9), t + rnd.nextInt((int) slack + 1)});
        }
        events.sort((a, b) -> Long.compare(a[3], b[3]));
        int i = 0;
        while (i < events.size()) {
            int take = Math.min(1 + rnd.nextInt(12), events.size() - i);
            Object[][] rows = new Object[take][];
            for (int k = 0; k < take; k++) {
                long[] e = events.get(i + k);
                rows[k] = row(e[0], "S" + e[1], (int) e[2], e[2] * 0.5);
            }
            ingest.onBatch(raw(rows));
            i += take;
        }
    }

    private void assertSameAsHandBuilt(String sql, Pipeline handBuilt) {
        for (long seed = 0; seed < 30; seed++) {
            IngestSettings settings = IngestSettings.defaults().withSlack(3).withBatchSize(16);
            Catalog c = new Catalog().register(trades(TickUnit.MILLISECONDS).withIngest(settings));
            Rows sqlOut = new Rows();
            CompiledQuery q = QueryCompiler.compile(sql, c);
            q.output(sqlOut);
            feed(q.input(), seed, 3);
            q.close();
            assertEquals(run(handBuilt, settings, seed), sqlOut.rows, "seed " + seed);
        }
    }

    @Test
    void tumblingMatchesTheHandBuiltPipeline() {
        assertSameAsHandBuilt(
                "SELECT symbol, COUNT(*) AS n, SUM(qty) AS total, window_start, window_end "
                        + "FROM trades GROUP BY symbol, TUMBLE(10ms)",
                sink -> {
                    TumblingAggregate agg = TumblingAggregate.from(TRADES).size(10).groupBy("symbol")
                            .count("n").sum("total", "qty").build();
                    agg.connect(sink);
                    return agg;
                });
    }

    @Test
    void hoppingMatchesTheHandBuiltPipeline() {
        assertSameAsHandBuilt(
                "SELECT symbol, COUNT(*) AS n, SUM(qty) AS total, window_start, window_end "
                        + "FROM trades GROUP BY symbol, HOP(10ms, 4ms)",
                sink -> {
                    HoppingAggregate agg = HoppingAggregate.from(TRADES).size(10).slide(4).groupBy("symbol")
                            .count("n").sum("total", "qty").build();
                    agg.connect(sink);
                    return agg;
                });
    }

    @Test
    void sessionMatchesTheHandBuiltPipeline() {
        assertSameAsHandBuilt(
                "SELECT symbol, COUNT(*) AS n, SUM(qty) AS total, window_start, window_end "
                        + "FROM trades GROUP BY symbol, SESSION(3ms)",
                sink -> {
                    SessionAggregate agg = SessionAggregate.from(TRADES).gap(3).groupBy("symbol")
                            .count("n").sum("total", "qty").build();
                    agg.connect(sink);
                    return agg;
                });
    }

    @Test
    void twoQueriesOnOneStreamAreIndependent() {
        Catalog c = catalog();
        Rows a = new Rows();
        Rows b = new Rows();
        CompiledQuery qa = QueryCompiler.compile("SELECT COUNT(*) AS n FROM trades GROUP BY TUMBLE(10ms)", c);
        CompiledQuery qb = QueryCompiler.compile("SELECT COUNT(*) AS n FROM trades USE TIMESTAMP alt GROUP BY TUMBLE(10ms)", c);
        qa.output(a);
        qb.output(b);
        qa.input().onBatch(raw(new Object[] {1, "A", 1, 1.0, 100}, new Object[] {2, "A", 1, 1.0, 200}));
        qb.input().onBatch(raw(new Object[] {1, "A", 1, 1.0, 100}, new Object[] {2, "A", 1, 1.0, 200}));
        qa.close();
        qb.close();
        assertEquals(List.of("2"), a.data());
        assertEquals(List.of("1", "1"), b.data());
    }

    // ---- ticks ----

    @Test
    void ticksInDurations() {
        dev.leat.sql.Query q = dev.leat.sql.Sql.parse("SELECT symbol FROM trades JOIN x ON a = b WITHIN 1500ms");
        dev.leat.sql.DurationLiteral d = q.join().get().within();
        assertEquals(1500, TickUnit.MILLISECONDS.ticksIn(d).getAsLong());
        assertEquals(1_500_000, TickUnit.MICROSECONDS.ticksIn(d).getAsLong());
        assertTrue(TickUnit.SECONDS.ticksIn(d).isEmpty(), "1.5 seconds is not a whole number of seconds");
        assertTrue(TickUnit.MINUTES.ticksIn(d).isEmpty());
    }

    // ---- errors ----

    @Test
    void errorCodes() {
        assertEquals("E101", errorCode("SELECT * FROM nope"));
        assertEquals("E102", errorCode("SELECT nope FROM trades"));
        assertEquals("E102", errorCode("SELECT x.symbol FROM trades"));
        assertEquals("E102", errorCode("SELECT window_start FROM trades"));
        assertEquals("E102", errorCode("SELECT symbol FROM trades WHERE window_start > 1"));
        assertEquals("E103", errorCode("SELECT COUNT(*) AS n FROM trades"));
        assertEquals("E103", errorCode("SELECT symbol FROM trades WHERE COUNT(*) > 1"));
        assertEquals("E103", errorCode("SELECT symbol FROM trades GROUP BY symbol"));
        assertEquals("E105", errorCode("SELECT symbol FROM trades WHERE symbol > 1.5"));
        assertEquals("E105", errorCode("SELECT symbol FROM trades WHERE qty"));
        assertEquals("E105", errorCode("SELECT symbol + 1 AS x FROM trades"));
        assertEquals("E105", errorCode("SELECT qty % 1.5 AS x FROM trades"));
        assertEquals("E105", errorCode("SELECT NOT qty AS x FROM trades"));
        assertEquals("E105", errorCode("SELECT SQRT(qty) AS x FROM trades"));
        assertEquals("E105", errorCode("SELECT SUM(symbol) AS s FROM trades GROUP BY TUMBLE(10ms)"));
        assertEquals("E105", errorCode("SELECT AVG(symbol) AS s FROM trades GROUP BY TUMBLE(10ms)"));
        assertEquals("E106", errorCode("SELECT price FROM trades GROUP BY symbol, TUMBLE(10ms)"));
        assertEquals("E106", errorCode("SELECT * FROM trades GROUP BY TUMBLE(10ms)"));
        assertEquals("E107", errorCode("SELECT COUNT(*) AS n FROM trades GROUP BY TUMBLE(0ms)"));
        assertEquals("E107", errorCode("SELECT COUNT(*) AS n FROM trades GROUP BY HOP(5ms, 10ms)"));
        assertEquals("E108", errorCode("SELECT symbol AS a, price AS a FROM trades"));
        assertEquals("E108", errorCode("SELECT COUNT(*) AS n, SUM(qty) AS n FROM trades GROUP BY TUMBLE(10ms)"));
    }

    @Test
    void theBinderChecksWindowParametersEvenForTreesTheParserDidNotBuild() {
        dev.leat.sql.DurationUnit ms = dev.leat.sql.DurationUnit.MILLISECONDS;
        dev.leat.sql.Query hop = new dev.leat.sql.Query(
                new dev.leat.sql.Projection.Items(List.of(new dev.leat.sql.SelectItem(
                        new dev.leat.sql.Expr.FunctionCall("COUNT", true, List.of()), java.util.Optional.of("n")))),
                new dev.leat.sql.TableRef("trades", java.util.Optional.empty(), java.util.Optional.empty()),
                java.util.Optional.empty(), java.util.Optional.empty(), List.of(),
                java.util.Optional.of(new dev.leat.sql.Window.Hop(
                        new dev.leat.sql.DurationLiteral(5, ms), new dev.leat.sql.DurationLiteral(10, ms))));
        assertEquals("E107", assertThrows(QueryException.class, () -> Binder.bind(hop, catalog())).code());
    }

    @Test
    void windowSizesMustBeAWholeNumberOfTicks() {
        Catalog seconds = new Catalog().register(trades(TickUnit.SECONDS));
        assertEquals("E107", errorCode("SELECT COUNT(*) AS n FROM trades GROUP BY TUMBLE(1500ms)", () -> seconds));
        assertEquals("E107", errorCode("SELECT 1500ms AS x FROM trades", () -> seconds));
    }

    @Test
    void eventTimeColumnRules() {
        Catalog noDefault = new Catalog().register(StreamDef.of("trades", TRADES, TickUnit.MILLISECONDS));
        assertEquals("E109", errorCode("SELECT symbol FROM trades", () -> noDefault));
        assertEquals("E110", errorCode("SELECT symbol FROM trades USE TIMESTAMP nope"));
        assertEquals("E110", errorCode("SELECT symbol FROM trades USE TIMESTAMP symbol"));
        assertEquals("E110", errorCode("SELECT symbol FROM trades USE TIMESTAMP price"));
        Catalog badDefault = new Catalog().register(StreamDef.of("trades", TRADES, TickUnit.MILLISECONDS)
                .withDefaultTimeColumn("price"));
        assertEquals("E110", errorCode("SELECT symbol FROM trades", () -> badDefault));
        // USE TIMESTAMP overrides a bad default.
        QueryCompiler.compile("SELECT symbol FROM trades USE TIMESTAMP ts", badDefault);
    }

    @Test
    void joinsAreNotPlannedYet() {
        assertThrows(UnsupportedOperationException.class,
                () -> QueryCompiler.compile("SELECT a.symbol FROM trades AS a JOIN trades AS b ON a.symbol = b.symbol WITHIN 1s", catalog()));
    }

    @Test
    void catalogRejectsDuplicateStreams() {
        assertThrows(IllegalArgumentException.class, () -> catalog().register(trades(TickUnit.SECONDS)));
    }
}
