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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.ingest.IngestSettings;
import dev.leat.ingest.RecordWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** {@link CompiledQuery#onBadRow}: rows an expression fails on are skipped and reported. */
class BadRowTest {

    record Event(long ts, String key, int v, int d, Double px) {}

    private static Event event(long ts, String key, int v, int d) {
        return new Event(ts, key, v, d, null);
    }

    private static final List<Event> EVENTS = List.of(
            event(1, "a", 10, 2), event(2, "a", 20, 0), event(3, "b", 30, 3), event(4, "b", 40, 0), event(12, "a", 50, 5));

    private static Engine engine(int batchSize) {
        return new Engine().register(StreamDef.of("s", Event.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                .withIngest(IngestSettings.defaults().withBatchSize(batchSize)));
    }

    /** What a query over some events gave. */
    private record Result(List<String> rows, List<BadRow> bad) {
        /** Each bad row as its time and its values. */
        List<String> badText() {
            return bad.stream().map(b -> b.eventTime() + " " + b.values()).toList();
        }
    }

    private static Result run(String sql, int batchSize, List<Event> events) {
        Result result = new Result(new ArrayList<>(), new ArrayList<>());
        try (Engine engine = engine(batchSize)) {
            engine.query(sql).onRow(row -> result.rows().add(row.toString())).onBadRow(result.bad()::add);
            RecordWriter<Event> w = engine.writer("s", Event.class);
            events.forEach(w::append);
        }
        return result;
    }

    private static Result run(String sql) {
        return run(sql, 1024, EVENTS);
    }

    @Test
    void aBadRowInTheSelectListIsSkippedAndReportedWithItsStreamColumns() {
        Result r = run("SELECT ts, v / d AS q FROM s");
        assertEquals(List.of("Row(ts=1, q=5)", "Row(ts=3, q=10)", "Row(ts=12, q=10)"), r.rows());
        assertEquals(List.of("2 {ts=2, key=a, v=20, d=0, px=null}", "4 {ts=4, key=b, v=40, d=0, px=null}"), r.badText());
        assertEquals("R201: division by zero", r.bad().get(0).error().getMessage());
        assertThrows(UnsupportedOperationException.class, () -> r.bad().get(0).values().clear());
    }

    @Test
    void aRowThatFailsInSeveralColumnsIsReportedOnce() {
        Result r = run("SELECT v / d AS a, v % d AS b, 1.0 / d AS c, v / d > 1 AS e FROM s");
        assertEquals(3, r.rows().size());
        assertEquals(List.of(2L, 4L), r.bad().stream().map(BadRow::eventTime).toList());
    }

    @Test
    void aBadRowInWhereIsSkipped() {
        Result r = run("SELECT ts FROM s WHERE v / d >= 10");
        assertEquals(List.of("Row(ts=3)", "Row(ts=12)"), r.rows());
        assertEquals(List.of(2L, 4L), r.bad().stream().map(BadRow::eventTime).toList());
    }

    @Test
    void aRowThatWhereRemovesIsNotBad() {
        Result r = run("SELECT ts, v / d AS q FROM s WHERE d <> 0");
        assertEquals(3, r.rows().size());
        assertEquals(List.of(), r.bad());
    }

    @Test
    void aBadRowCountsInNoAggregate() {
        Result r = run("SELECT key, COUNT(*) AS n, SUM(v / d) AS q FROM s GROUP BY key, TUMBLE(10ms)");
        assertEquals(List.of("Row(key=a, n=1, q=5)", "Row(key=b, n=1, q=10)", "Row(key=a, n=1, q=10)"), r.rows());
        assertEquals(List.of("2 {ts=2, key=a, v=20, d=0, px=null}", "4 {ts=4, key=b, v=40, d=0, px=null}"), r.badText());
    }

    @Test
    void aBadGroupIsReportedByItsKeysWindowAndSelectedAggregates() {
        // Key a in the first window has divisors 2 and 0, so its MIN(d) is 0; key b the same.
        Result r = run("SELECT key, v % 7 + 1, COUNT(*) AS n, SUM(v) / MIN(d) AS q FROM s GROUP BY key, v % 7 + 1, TUMBLE(10ms)");
        assertEquals(List.of("Row(key=a, col2=4, n=1, q=5)", "Row(key=b, col2=3, n=1, q=10)", "Row(key=a, col2=2, n=1, q=10)"),
                r.rows());
        assertEquals(List.of("0 {key=a, col2=7, n=1, window_start=0, window_end=10}",
                "0 {key=b, col2=6, n=1, window_start=0, window_end=10}"), r.badText());
    }

    @Test
    void keysThatAreNotSelectedStillIdentifyABadGroup() {
        Result r = run("SELECT SUM(v) / MIN(d) AS q FROM s GROUP BY key, v + 1, TUMBLE(10ms)");
        assertEquals(List.of("0 {key=a, key2=21, window_start=0, window_end=10}",
                "0 {key=b, key2=41, window_start=0, window_end=10}"), r.badText());
    }

    @Test
    void aBadGroupWhoseColumnsShareANameReportsTheFirst() {
        Result r = run("SELECT COUNT(*) AS key, SUM(v) / MIN(d) AS q FROM s GROUP BY key, v, TUMBLE(10ms)");
        assertEquals("0 {key=a, v=20, window_start=0, window_end=10}", r.badText().get(0));
    }

    @Test
    void aBadJoinedRowHasTheColumnsOfBothStreams() {
        Result r = run("SELECT a.v / b.d AS q FROM s AS a JOIN s AS b ON a.key = b.key AND a.ts = b.ts WITHIN 1ms");
        assertEquals(3, r.rows().size());
        assertEquals(2, r.bad().size());
        Map<String, Object> values = r.bad().get(0).values();
        assertEquals(20, values.get("a.v"));
        assertEquals(0, values.get("b.d"));
        assertEquals(10, values.size());
    }

    @Test
    void windowsStillCloseWhenEveryRowIsBad() {
        List<String> rows = new ArrayList<>();
        List<Long> watermarks = new ArrayList<>();
        try (Engine engine = engine(1024)) {
            engine.query("SELECT v / d AS q FROM s").onBadRow(bad -> { }).onRow(new RowHandler() {
                @Override
                public void onRow(Row row) {
                    rows.add(row.toString());
                }

                @Override
                public void onWatermark(long time) {
                    watermarks.add(time);
                }
            });
            RecordWriter<Event> w = engine.writer("s", Event.class);
            w.append(event(1, "a", 1, 0));
            w.watermark(100);
            assertEquals(List.of(100L), watermarks);
        }
        assertEquals(List.of(), rows);
    }

    @Test
    void withoutAHandlerTheQueryStops() {
        Engine engine = engine(1024);
        CompiledQuery q = engine.query("SELECT v / d AS q FROM s").onRow(row -> { });
        engine.writer("s", Event.class).append(event(1, "a", 1, 0));
        QueryRuntimeException e = assertThrows(QueryRuntimeException.class, engine::close);
        assertSame(e, q.failure().orElseThrow());
        assertThrows(NullPointerException.class, () -> q.onBadRow(null));
    }

    @Test
    void anExceptionFromTheBadRowHandlerStopsTheQuery() {
        Engine engine = engine(1024);
        IllegalStateException mine = new IllegalStateException("mine");
        CompiledQuery q = engine.query("SELECT ts FROM s WHERE v / d > 0").onRow(row -> { }).onBadRow(bad -> {
            throw mine;
        });
        engine.writer("s", Event.class).append(event(1, "a", 1, 0));
        assertSame(mine, assertThrows(IllegalStateException.class, engine::close));
        assertSame(mine, q.failure().orElseThrow());
    }

    @Test
    void anExceptionFromTheResultHandlerIsNotABadRow() {
        Engine engine = engine(1024);
        List<BadRow> bad = new ArrayList<>();
        engine.query("SELECT ts, v / d AS q FROM s").onBadRow(bad::add).onRow(row -> {
            throw new QueryRuntimeException("from the handler");
        });
        engine.writer("s", Event.class).append(event(1, "a", 1, 1));
        assertThrows(QueryRuntimeException.class, engine::close);
        assertTrue(bad.isEmpty());
    }

    /** Skipping bad rows gives what the query gives for input that never had them. */
    @Test
    void skippingMatchesLeavingTheRowsOut() {
        List<String> queries = List.of(
                "SELECT ts, v / d AS q, v % d AS m FROM s WHERE 100 / d > 10",
                "SELECT key, COUNT(*) AS n, SUM(v / d) AS q, window_start FROM s GROUP BY key, TUMBLE(10ms)",
                "SELECT v / d AS k, COUNT(*) AS n, window_start FROM s GROUP BY v / d, HOP(20ms, 5ms)",
                "SELECT key, MAX(v / d) AS q, window_start, window_end FROM s GROUP BY key, SESSION(3ms)");
        Random random = new Random(42);
        for (int round = 0; round < 100; round++) {
            List<Event> all = new ArrayList<>();
            long ts = 0;
            for (int i = random.nextInt(200); i >= 0; i--) {
                ts += random.nextInt(4);
                all.add(event(ts, "k" + random.nextInt(3), random.nextInt(50), random.nextInt(4)));
            }
            List<Event> clean = all.stream().filter(e -> e.d() != 0).toList();
            int batchSize = 1 + random.nextInt(20);
            for (String sql : queries) {
                Result skipped = run(sql, batchSize, all);
                assertEquals(run(sql, batchSize, clean).rows(), skipped.rows(), sql);
                assertEquals(all.size() - clean.size(), skipped.bad().size(), sql);
            }
        }
    }
}
