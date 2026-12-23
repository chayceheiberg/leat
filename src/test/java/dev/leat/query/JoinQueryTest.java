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

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.ingest.Ingest;
import dev.leat.ingest.IngestSettings;
import dev.leat.operator.Receiver;
import dev.leat.internal.operator.TemporalJoin;
import dev.leat.query.SqlSyntaxException;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class JoinQueryTest {

    private static final Schema TRADES = Schema.builder()
            .addLong("ts").addObject("symbol", String.class).addDouble("price").addInt("qty").addLong("alt").build();
    private static final Schema QUOTES = Schema.builder()
            .addLong("ts").addObject("symbol", String.class).addDouble("bid").build();

    private static final String JOIN = "FROM trades AS t JOIN quotes AS q ON t.symbol = q.symbol WITHIN 2ms";

    /** Collects result rows as text, with the event time of each, and watermarks as "W t". */
    private static final class Rows implements Receiver {
        final List<String> rows = new ArrayList<>();
        final List<Long> times = new ArrayList<>();

        @Override
        public void onBatch(Batch b) {
            for (int r = 0; r < b.count(); r++) {
                if (b.kind(r) == EventKind.WATERMARK) {
                    rows.add("W" + b.syncTimes()[r]);
                } else if (!b.filtered().get(r)) {
                    rows.add(QueryCompilerTest.text(b, r));
                    times.add(b.syncTimes()[r]);
                }
            }
            b.release();
        }

        List<String> data() {
            return rows.stream().filter(r -> !r.startsWith("W")).toList();
        }
    }

    private static Catalog catalog() {
        return new Catalog()
                .register(StreamDef.of("trades", TRADES, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))
                .register(StreamDef.of("quotes", QUOTES, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
    }

    private static Batch trades(Object[]... rows) {
        Batch b = Batch.create(TRADES, Math.max(rows.length, 1));
        for (Object[] row : rows) {
            int i = b.add(EventKind.INTERVAL, 0, 0);
            b.longColumn(0).values()[i] = ((Number) row[0]).longValue();
            b.objectColumn(1).values()[i] = row[1];
            b.doubleColumn(2).values()[i] = ((Number) row[2]).doubleValue();
            b.intColumn(3).values()[i] = row.length > 3 ? ((Number) row[3]).intValue() : 0;
            b.longColumn(4).values()[i] = row.length > 4 ? ((Number) row[4]).longValue() : 0;
        }
        return b;
    }

    private static Batch quotes(Object[]... rows) {
        Batch b = Batch.create(QUOTES, Math.max(rows.length, 1));
        for (Object[] row : rows) {
            int i = b.add(EventKind.INTERVAL, 0, 0);
            b.longColumn(0).values()[i] = ((Number) row[0]).longValue();
            b.objectColumn(1).values()[i] = row[1];
            b.doubleColumn(2).values()[i] = ((Number) row[2]).doubleValue();
        }
        return b;
    }

    private static Object[] trade(long ts, String symbol, double price) {
        return new Object[] {ts, symbol, price};
    }

    private static Object[] quote(long ts, String symbol, double bid) {
        return new Object[] {ts, symbol, bid};
    }

    private static Rows run(String sql, Batch tradeRows, Batch quoteRows) {
        Rows out = new Rows();
        CompiledQuery q = QueryCompiler.compile(sql, catalog());
        q.output(out);
        q.input("t").onBatch(tradeRows);
        q.input("q").onBatch(quoteRows);
        q.close();
        return out;
    }

    private static String errorCode(String sql) {
        return errorCode(sql, JoinQueryTest::catalog);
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

    @Test
    void specExample() {
        Rows out = run("SELECT t.symbol, t.price, q.bid " + JOIN,
                trades(new Object[] {10, "A", 5.0, 100}),
                quotes(quote(9, "A", 4.9), quote(13, "A", 5.1)));
        // The quote at 13 is 3 ticks away, so only the quote at 9 matches. The row's event time is
        // the later of the two, 10.
        assertEquals(List.of("A|5.0|4.9"), out.data());
        assertEquals(List.of(10L), out.times);
    }

    @Test
    void joinedRowTimeIsTheLaterOfTheTwo() {
        Rows out = run("SELECT t.price, q.bid " + JOIN,
                trades(trade(10, "A", 1.0)),
                quotes(quote(9, "A", 3.0), quote(11, "A", 2.0)));
        assertEquals(List.of("1.0|3.0", "1.0|2.0"), out.data());
        assertEquals(List.of(10L, 11L), out.times);
    }

    @Test
    void extraOnConditionsFilterJoinedRows() {
        Rows out = run("SELECT t.price, q.bid FROM trades AS t JOIN quotes AS q "
                        + "ON t.symbol = q.symbol AND t.price > q.bid WITHIN 5ms",
                trades(trade(10, "A", 5.0)),
                quotes(quote(9, "A", 4.9), quote(11, "A", 5.5)));
        assertEquals(List.of("5.0|4.9"), out.data());
    }

    @Test
    void whereAndExpressionsSeeBothSides() {
        Rows out = run("SELECT t.symbol, t.price - q.bid AS spread, qty * 2 AS q2 " + JOIN
                        + " WHERE q.bid < t.price",
                trades(new Object[] {10, "A", 5.0, 4}, new Object[] {10, "B", 1.0, 1}),
                quotes(quote(9, "A", 4.5), quote(9, "B", 3.0)));
        // Only A passes: its bid is below the price. qty is only in trades, so it needs no alias.
        assertEquals(List.of("A|0.5|8"), out.data());
    }

    @Test
    void multipleKeys() {
        Rows out = run("SELECT t.price, q.bid FROM trades AS t JOIN quotes AS q "
                        + "ON t.symbol = q.symbol AND t.ts = q.ts WITHIN 2ms",
                trades(trade(10, "A", 1.0), trade(11, "A", 2.0)),
                quotes(quote(10, "A", 7.0), quote(12, "A", 8.0)));
        // Only pairs whose ts are equal match: the one at 10.
        assertEquals(List.of("1.0|7.0"), out.data());
    }

    @Test
    void theKeyEqualityMayBeWrittenInEitherOrder() {
        Rows out = run("SELECT t.price, q.bid FROM trades AS t JOIN quotes AS q ON q.symbol = t.symbol WITHIN 2ms",
                trades(trade(10, "A", 1.0), trade(10, "B", 2.0)),
                quotes(quote(9, "A", 7.0), quote(9, "B", 8.0)));
        assertEquals(List.of("1.0|7.0", "2.0|8.0"), out.data());
    }

    @Test
    void keyColumnsMayHaveDifferentNamesOnEachSide() {
        // trades.alt matches quotes.ts, written both ways round.
        for (String on : List.of("t.alt = q.ts", "q.ts = t.alt")) {
            Rows out = run("SELECT t.price, q.bid FROM trades AS t JOIN quotes AS q ON " + on + " WITHIN 10ms",
                    trades(new Object[] {10, "A", 1.0, 0, 5}, new Object[] {10, "B", 2.0, 0, 6}),
                    quotes(quote(5, "X", 7.0), quote(7, "Y", 8.0)));
            assertEquals(List.of("1.0|7.0"), out.data(), on);
        }
    }

    @Test
    void columnsInOnlyOneSideNeedNoAlias() {
        Rows out = run("SELECT price, bid " + JOIN,
                trades(trade(10, "A", 1.0)), quotes(quote(10, "A", 2.0)));
        assertEquals(List.of("1.0|2.0"), out.data());
    }

    @Test
    void selectStarNamesColumnsByAlias() {
        CompiledQuery q = QueryCompiler.compile("SELECT * " + JOIN, catalog());
        assertEquals(List.of("t.ts", "t.symbol", "t.price", "t.qty", "t.alt", "q.ts", "q.symbol", "q.bid"),
                q.outputNames());
        assertEquals(List.of("t", "q"), q.inputAliases());
    }

    @Test
    void aWindowOverAJoin() {
        Rows out = run("SELECT t.symbol, COUNT(*) AS n, window_start FROM trades AS t JOIN quotes AS q "
                        + "ON t.symbol = q.symbol WITHIN 5ms GROUP BY t.symbol, TUMBLE(10ms)",
                trades(trade(10, "A", 1.0), trade(12, "B", 1.0)),
                quotes(quote(9, "A", 1.0), quote(11, "A", 1.0), quote(13, "B", 1.0)));
        // Pairs: (10, 9) and (10, 11) for A, at times 10 and 11; (12, 13) for B at time 13.
        assertEquals(List.of("A|2|10", "B|1|10"), out.data());
    }

    @Test
    void eachSideCanUseItsOwnTimeColumn() {
        Rows out = run("SELECT t.price, q.bid FROM trades AS t USE TIMESTAMP alt JOIN quotes AS q "
                        + "ON t.symbol = q.symbol WITHIN 2ms",
                trades(new Object[] {999, "A", 1.0, 0, 10}),
                quotes(quote(9, "A", 2.0)));
        assertEquals(List.of("1.0|2.0"), out.data());
        assertEquals(List.of(10L), out.times);
    }

    @Test
    void aStreamCanBeJoinedWithItself() {
        Rows out = new Rows();
        CompiledQuery q = QueryCompiler.compile("SELECT a.qty AS x, b.qty AS y FROM trades AS a "
                + "JOIN trades AS b ON a.symbol = b.symbol WITHIN 1ms", catalog());
        q.output(out);
        Object[][] data = {new Object[] {1, "A", 1.0, 1}, new Object[] {2, "A", 1.0, 2}};
        q.input("a").onBatch(trades(data));
        q.input("b").onBatch(trades(data));
        q.close();
        assertEquals(4, out.data().size());
        assertEquals(List.of("1|1", "1|2", "2|1", "2|2"), out.data().stream().sorted().toList());
    }

    @Test
    void inputsAreChosenByAlias() {
        CompiledQuery q = QueryCompiler.compile("SELECT t.price " + JOIN, catalog());
        assertThrows(IllegalStateException.class, q::input);
        assertThrows(IllegalArgumentException.class, () -> q.input("zz"));
        assertEquals(TRADES, q.input("t").getClass() == Ingest.class ? TRADES : null);
        assertEquals(List.of("t", "q"), q.inputAliases());
    }

    // ---- errors ----

    @Test
    void errorCodes() {
        assertEquals("E101", errorCode("SELECT 1 AS x FROM trades AS t JOIN nope AS q ON t.symbol = q.symbol WITHIN 1ms"));
        assertEquals("E111", errorCode("SELECT 1 AS x FROM trades JOIN trades ON trades.symbol = trades.symbol WITHIN 1ms"));
        assertEquals("E102", errorCode("SELECT symbol " + JOIN));
        assertEquals("E102", errorCode("SELECT x.price " + JOIN));
        assertEquals("E102", errorCode("SELECT q.qty " + JOIN));
        assertEquals("E104", errorCode("SELECT t.price FROM trades AS t JOIN quotes AS q ON t.symbol = q.symbol"));
        assertEquals("E105", errorCode("SELECT t.price FROM trades AS t JOIN quotes AS q ON t.qty = q.bid WITHIN 1ms"));
        assertEquals("E105", errorCode("SELECT t.price FROM trades AS t JOIN quotes AS q ON t.price > q.bid WITHIN 1ms"));
        assertEquals("E105", errorCode("SELECT t.price FROM trades AS t JOIN quotes AS q ON t.symbol = 'A' WITHIN 1ms"));
        assertEquals("E108", errorCode("SELECT t.symbol, q.symbol " + JOIN));
        assertEquals("E106", errorCode("SELECT q.bid, COUNT(*) AS n " + JOIN.replace("WITHIN 2ms", "WITHIN 2ms GROUP BY t.symbol, TUMBLE(10ms)")));
    }

    @Test
    void streamsInOneQueryMustShareATickUnit() {
        Catalog mixed = new Catalog()
                .register(StreamDef.of("trades", TRADES, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))
                .register(StreamDef.of("quotes", QUOTES, TickUnit.SECONDS).withDefaultTimeColumn("ts"));
        assertEquals("E112", errorCode("SELECT t.price " + JOIN, () -> mixed));
    }

    @Test
    void eachSideNeedsAnEventTimeColumn() {
        Catalog noQuoteTime = new Catalog()
                .register(StreamDef.of("trades", TRADES, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"))
                .register(StreamDef.of("quotes", QUOTES, TickUnit.MILLISECONDS));
        assertEquals("E109", errorCode("SELECT t.price " + JOIN, () -> noQuoteTime));
        assertEquals("E110", errorCode("SELECT t.price FROM trades AS t JOIN quotes AS q USE TIMESTAMP symbol "
                + "ON t.symbol = q.symbol WITHIN 1ms"));
    }

    // ---- SQL gives the same results as the hand-built pipeline ----

    @Test
    void matchesTheHandBuiltPipeline() {
        for (long seed = 0; seed < 30; seed++) {
            IngestSettings settings = IngestSettings.defaults().withSlack(2).withBatchSize(8);
            Catalog c = new Catalog()
                    .register(StreamDef.of("trades", TRADES, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts").withIngest(settings))
                    .register(StreamDef.of("quotes", QUOTES, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts").withIngest(settings));
            Rows sqlOut = new Rows();
            CompiledQuery q = QueryCompiler.compile(
                    "SELECT * FROM trades AS t JOIN quotes AS q ON t.symbol = q.symbol WITHIN 3ms", c);
            q.output(sqlOut);

            Rows handOut = new Rows();
            Ingest tradesIn = new Ingest(TRADES, "ts", settings);
            Ingest quotesIn = new Ingest(QUOTES, "ts", settings);
            TemporalJoin join = TemporalJoin.builder(TRADES, QUOTES).on("symbol", "symbol").within(3)
                    .leftPrefix("t.").rightPrefix("q.").build();
            tradesIn.connect(join.left());
            quotesIn.connect(join.right());
            join.connect(handOut);

            Random rnd = new Random(seed);
            for (int step = 0; step < 40; step++) {
                long base = step * 2L;
                Object[][] tr = new Object[1 + rnd.nextInt(3)][];
                for (int i = 0; i < tr.length; i++) {
                    tr[i] = new Object[] {base + rnd.nextInt(3), "S" + rnd.nextInt(3), rnd.nextInt(9) * 0.5, rnd.nextInt(5)};
                }
                Object[][] qu = new Object[1 + rnd.nextInt(3)][];
                for (int i = 0; i < qu.length; i++) {
                    qu[i] = new Object[] {base + rnd.nextInt(3), "S" + rnd.nextInt(3), rnd.nextInt(9) * 0.5};
                }
                // Feed the same rows to both pipelines. The hand-built one needs its own copies, because
                // a batch belongs to whoever receives it.
                q.input("t").onBatch(trades(tr));
                q.input("q").onBatch(quotes(qu));
                tradesIn.onBatch(trades(tr));
                quotesIn.onBatch(quotes(qu));
            }
            q.close();
            tradesIn.close();
            quotesIn.close();
            assertEquals(handOut.rows, sqlOut.rows, "seed " + seed);
            assertEquals(handOut.times, sqlOut.times, "seed " + seed);
        }
    }
}
