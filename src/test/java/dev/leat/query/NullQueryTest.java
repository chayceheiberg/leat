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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.NonNull;
import dev.leat.batch.Schema;
import dev.leat.ingest.RecordWriter;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Nulls in queries: three-valued logic, propagation, COALESCE, aggregates, grouping and joins. */
class NullQueryTest {

    record S(long ts, @NonNull String sym, Double px, Integer qty, Boolean flag, String venue) {}

    record L(long ts, Integer k, String v, String note) {}

    record P(long ts, String name) {}

    record R(long ts, Integer k, String w, Double amt) {}

    /** Five rows; a row's nulls are in px, qty, flag and venue. */
    private static final List<S> DATA = List.of(
            new S(1, "A", 10.0, 5, true, "X"),
            new S(2, "B", null, 7, false, null),
            new S(3, "C", 20.0, null, null, "Y"),
            new S(4, "D", null, null, null, null),
            new S(5, "E", 30.0, 1, true, "X"));

    private static String cell(Row r, int c, SqlType type) {
        if (r.isNull(c)) {
            return "NULL";
        }
        return switch (type.storage()) {
            case LONG -> String.valueOf(r.getLong(c));
            case INT -> String.valueOf(r.getInt(c));
            case DOUBLE -> String.valueOf(r.getDouble(c));
            case BOOLEAN -> String.valueOf(r.getBoolean(c));
            case OBJECT -> String.valueOf(r.getObject(c));
        };
    }

    /** Runs {@code sql} over DATA and returns each result row as {@code a/b/c}. */
    private static List<String> run(String sql) {
        return runWith(sql, null);
    }

    private static List<String> runWith(String sql, java.util.function.Consumer<CompiledQuery> inspect) {
        List<String> rows = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("s", S.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query(sql);
            List<SqlType> types = q.outputTypes();
            q.onRow(row -> {
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < types.size(); c++) {
                    sb.append(c > 0 ? "/" : "").append(cell(row, c, types.get(c)));
                }
                rows.add(sb.toString());
            });
            if (inspect != null) {
                inspect.accept(q);
            }
            RecordWriter<S> w = engine.writer("s", S.class);
            DATA.forEach(w::append);
        }
        return rows;
    }

    private static String code(String sql) {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("s", S.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.register(StreamDef.of("l", L.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.query(sql).onRow(r -> { });
            return "none";
        } catch (QueryException e) {
            return e.code();
        }
    }

    @Test
    void stringsAreNullableUnlessMarkedNonNull() {
        List<String> rows = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("p", P.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery isA = engine.query("SELECT ts FROM p WHERE name = 'a'");
            CompiledQuery isNull = engine.query("SELECT ts FROM p WHERE name IS NULL");
            CompiledQuery agg = engine.query("SELECT name, COUNT(*) AS n, MAX(name) AS m FROM p GROUP BY name, TUMBLE(10ms)");
            CompiledQuery all = engine.query("SELECT name FROM p").onRow(r -> { });
            assertTrue(all.outputSchema().isNullable(0));
            assertFalse(isA.outputSchema().isNullable(0));
            isA.onRow(r -> rows.add("a" + r.getLong("ts")));
            isNull.onRow(r -> rows.add("null" + r.getLong("ts")));
            agg.onRow(r -> rows.add("g " + r.getString("name") + "/" + r.getLong("n") + "/" + r.getString("m")));
            RecordWriter<P> w = engine.writer("p", P.class);
            w.append(new P(1, "a"));
            w.append(new P(2, null));
            w.append(new P(3, "b"));
        }
        assertEquals(List.of("a1", "null2", "g a/1/a", "g null/1/null", "g b/1/b"), rows);
    }

    // ---- reading nulls through ----

    @Test
    void selectedNullsArriveAsNullsAndStarKeepsThem() {
        assertEquals(List.of("1/10.0", "2/NULL", "3/20.0", "4/NULL", "5/30.0"), run("SELECT ts, px FROM s"));
        assertEquals(List.of("2/B/NULL/7/false/NULL", "3/C/20.0/NULL/NULL/Y"),
                run("SELECT * FROM s WHERE ts = 2 OR ts = 3"));
    }

    @Test
    void outputColumnsAreNullableExactlyWhenTheirExpressionCanBeNull() {
        runWith("SELECT ts, sym, px, px * 2 AS d, COALESCE(px, 0.0) AS c, px IS NULL AS n, venue FROM s", q -> {
            Schema out = q.outputSchema();
            assertEquals(List.of(false, false, true, true, false, false, true),
                    List.of(out.isNullable(0), out.isNullable(1), out.isNullable(2), out.isNullable(3),
                            out.isNullable(4), out.isNullable(5), out.isNullable(6)));
        });
        runWith("SELECT ts, sym, qty FROM s WHERE ts > 100", q -> {
            assertTrue(q.outputSchema().isNullable(2));
            assertFalse(q.outputSchema().isNullable(0));
            assertFalse(q.outputSchema().isNullable(1));
        });
    }

    // ---- comparisons, logic, WHERE ----

    @Test
    void whereKeepsOnlyRowsThatAreTrueSoUnknownIsDropped() {
        assertEquals(List.of("3", "5"), run("SELECT ts FROM s WHERE px > 15"));
        assertEquals(List.of("1"), run("SELECT ts FROM s WHERE NOT (px > 15)"));
        assertEquals(List.of("1", "3", "5"), run("SELECT ts FROM s WHERE px > 15 OR px <= 15"));
    }

    @Test
    void isNullAndIsNotNullAreNeverUnknown() {
        assertEquals(List.of("2", "4"), run("SELECT ts FROM s WHERE px IS NULL"));
        assertEquals(List.of("1", "3", "5"), run("SELECT ts FROM s WHERE px IS NOT NULL"));
        assertEquals(List.of("1/false", "2/true", "3/false", "4/true", "5/false"),
                run("SELECT ts, px IS NULL AS n FROM s"));
        assertEquals(List.of("4"), run("SELECT ts FROM s WHERE px IS NULL AND flag IS NULL"));
    }

    @Test
    void threeValuedAndOrFollowTheTruthTables() {
        // a = px > 15 (T for 3,5; F for 1; unknown for 2,4), b = qty > 0 (T for 1,2,5; unknown for 3,4)
        assertEquals(List.of("1/false/true", "2/NULL/true", "3/NULL/true", "4/NULL/NULL", "5/true/true"),
                run("SELECT ts, px > 15 AND qty > 0 AS a, px > 15 OR qty > 0 AS o FROM s"));
        // false beats unknown in AND, true beats unknown in OR
    }

    @Test
    void falseAndUnknownIsFalseAndTrueOrUnknownIsTrue() {
        // row 3: px = 20 so px > 100 is FALSE while qty > 0 is unknown; row 2: px is null, qty = 7 is true.
        assertEquals(List.of("1/false", "2/NULL", "3/false", "4/NULL", "5/false"),
                run("SELECT ts, px > 100 AND qty > 0 AS f FROM s"));
        assertEquals(List.of("1/true", "2/true", "3/true", "4/NULL", "5/true"),
                run("SELECT ts, px < 100 OR qty > 0 AS t FROM s"));
    }

    @Test
    void notOfUnknownIsUnknown() {
        assertEquals(List.of("1/false", "2/NULL", "3/true", "4/NULL", "5/true"),
                run("SELECT ts, NOT (px < 15) AS n FROM s"));
    }

    @Test
    void comparingWithTheNullLiteralIsAlwaysUnknown() {
        assertEquals(List.of(), run("SELECT ts FROM s WHERE px = NULL"));
        assertEquals(List.of(), run("SELECT ts FROM s WHERE NULL = px OR px <> NULL"));
        assertEquals(List.of("1/NULL", "2/NULL"), run("SELECT ts, px = NULL AS e FROM s WHERE ts < 3"));
        assertEquals(List.of(), run("SELECT ts FROM s WHERE NULL"));
        assertEquals(List.of("1", "2", "3", "4", "5"), run("SELECT ts FROM s WHERE NULL IS NULL"));
    }

    @Test
    void stringAndBooleanColumnsCompareLikeNumbers() {
        assertEquals(List.of("1", "5"), run("SELECT ts FROM s WHERE venue = 'X'"));
        assertEquals(List.of("3"), run("SELECT ts FROM s WHERE venue <> 'X'"));
        assertEquals(List.of("2", "4"), run("SELECT ts FROM s WHERE venue IS NULL"));
        assertEquals(List.of("1", "5"), run("SELECT ts FROM s WHERE flag = TRUE"));
        assertEquals(List.of("2"), run("SELECT ts FROM s WHERE flag = FALSE"));
        assertEquals(List.of("3", "4"), run("SELECT ts FROM s WHERE flag IS NULL"));
        assertEquals(List.of("1", "5"), run("SELECT ts FROM s WHERE venue BETWEEN 'W' AND 'X'"));
    }

    @Test
    void betweenWithANullIsUnknown() {
        assertEquals(List.of("1"), run("SELECT ts FROM s WHERE px BETWEEN 5 AND 15"));
        assertEquals(List.of(), run("SELECT ts FROM s WHERE px BETWEEN NULL AND 100"));
        assertEquals(List.of("1/true", "2/NULL", "3/false", "4/NULL", "5/false"),
                run("SELECT ts, px BETWEEN 5 AND 15 AS b FROM s"));
    }

    // ---- arithmetic ----

    @Test
    void arithmeticWithANullGivesNull() {
        assertEquals(List.of("1/20.0/6", "2/NULL/8", "3/40.0/NULL", "4/NULL/NULL", "5/60.0/2"),
                run("SELECT ts, px * 2 AS d, qty + 1 AS q FROM s"));
        assertEquals(List.of("1/-10.0", "2/NULL"), run("SELECT ts, -px AS n FROM s WHERE ts < 3"));
        assertEquals(List.of("1/10.0", "2/NULL"), run("SELECT ts, ABS(px) AS n FROM s WHERE ts < 3"));
        assertEquals(List.of("1/NULL", "2/NULL"), run("SELECT ts, px + NULL AS n FROM s WHERE ts < 3"));
    }

    @Test
    void aNullOperandNeverTriggersDivisionByZeroFromItsMeaninglessValue() {
        // qty is null in rows 3 and 4; the slot behind a null holds 0, which must not be divided by.
        assertEquals(List.of("1/2", "2/1", "3/NULL", "4/NULL", "5/10"), run("SELECT ts, 10 / qty AS d FROM s"));
        assertEquals(List.of("1/2", "2/0", "3/NULL", "4/NULL", "5/0"), run("SELECT ts, 7 % qty AS m FROM s"));
    }

    @Test
    void aRealZeroDivisorStillFailsTheQueryEvenNextToNulls() {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("s", S.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.query("SELECT 10 / qty AS d FROM s").onRow(r -> { });
            RecordWriter<S> w = engine.writer("s", S.class);
            w.append(new S(1, "A", 1.0, null, true, "X"));
            w.append(new S(2, "A", 1.0, 0, true, "X"));
            assertThrows(QueryRuntimeException.class, engine::close);
        }
    }

    // ---- COALESCE ----

    @Test
    void coalesceReturnsTheFirstNonNullAndWidensNumbers() {
        assertEquals(List.of("1/10.0", "2/0.0", "3/20.0", "4/0.0", "5/30.0"),
                run("SELECT ts, COALESCE(px, 0.0) AS p FROM s"));
        assertEquals(List.of("1/5.0", "2/7.0", "3/20.0", "4/99.0", "5/1.0"),
                run("SELECT ts, COALESCE(qty, px, 99) AS m FROM s"));
        assertEquals(List.of("1/X", "2/none", "3/Y", "4/none", "5/X"),
                run("SELECT ts, COALESCE(venue, 'none') AS v FROM s"));
        assertEquals(List.of("1/true", "2/false", "3/false", "4/false", "5/true"),
                run("SELECT ts, COALESCE(flag, FALSE) AS f FROM s"));
        assertEquals(List.of("1/X", "2/NULL"), run("SELECT ts, COALESCE(NULL, venue, NULL) AS x FROM s WHERE ts < 3"));
    }

    @Test
    void coalesceIsNullOnlyWhenEveryArgumentIsNull() {
        runWith("SELECT COALESCE(px, qty) AS a, COALESCE(px, 1.5) AS b, COALESCE(px, NULL) AS c FROM s", q -> {
            assertTrue(q.outputSchema().isNullable(0));
            assertFalse(q.outputSchema().isNullable(1));
            assertTrue(q.outputSchema().isNullable(2));
        });
        assertEquals(List.of("10.0", "7.0", "20.0", "NULL", "30.0"), run("SELECT COALESCE(px, qty) AS a FROM s"));
    }

    @Test
    void coalesceUsedInsideWhereAndArithmetic() {
        assertEquals(List.of("1", "2", "4"), run("SELECT ts FROM s WHERE COALESCE(px, 0) < 15"));
        assertEquals(List.of("1/11.0", "2/1.0", "3/21.0", "4/1.0", "5/31.0"),
                run("SELECT ts, COALESCE(px, 0) + 1 AS v FROM s"));
    }

    // ---- errors ----

    @Test
    void aBareNullHasNoTypeInAResult() {
        assertEquals("E113", code("SELECT NULL AS x FROM s"));
        assertEquals("E113", code("SELECT COALESCE(NULL, NULL) AS x FROM s"));
        assertEquals("E113", code("SELECT COUNT(*) FROM s GROUP BY NULL, TUMBLE(1s)"));
    }

    @Test
    void coalesceNeedsMatchingTypesAndTwoArguments() {
        assertEquals("E105", code("SELECT COALESCE(px) AS x FROM s"));
        assertEquals("E105", code("SELECT COALESCE(px, 'a') AS x FROM s"));
        assertEquals("E105", code("SELECT COALESCE(venue, 1) AS x FROM s"));
        assertEquals("E105", code("SELECT COALESCE(*) AS x FROM s"));
    }

    @Test
    void theEventTimeColumnCannotBeNullable() {
        try (Engine engine = new Engine()) {
            record Bad(Long ts, int v) {}
            engine.register(StreamDef.of("b", Bad.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            QueryException e = assertThrows(QueryException.class, () -> engine.query("SELECT v FROM b"));
            assertEquals("E110", e.code());
            assertTrue(e.getMessage().contains("nullable"), e.getMessage());
        }
    }

    // ---- aggregates and grouping ----

    @Test
    void aggregatesSkipNullsAndCountStarCountsRows() {
        assertEquals(List.of("5/3/60.0/20.0/1/Y/0"),
                run("SELECT COUNT(*) AS n, COUNT(px) AS cp, SUM(px) AS sp, AVG(px) AS ap, MIN(qty) AS mq, "
                        + "MAX(venue) AS mv, window_start FROM s GROUP BY TUMBLE(10ms)"));
        assertEquals(List.of("13/3"), run("SELECT SUM(qty) AS s, COUNT(qty) AS c FROM s GROUP BY TUMBLE(10ms)"));
    }

    @Test
    void anAggregateOverOnlyNullsIsNullButCountIsZero() {
        // Row 4 has a null in every column that is aggregated.
        assertEquals(List.of("NULL/NULL/NULL/NULL/0/1"),
                run("SELECT SUM(px) AS s, AVG(px) AS a, MIN(venue) AS m, MAX(qty) AS x, COUNT(px) AS c, COUNT(*) AS n "
                        + "FROM s WHERE ts = 4 GROUP BY TUMBLE(10ms)"));
        // Rows 2 and 4 together: qty is 7 in row 2, so only the px and venue aggregates are all null.
        assertEquals(List.of("NULL/NULL/NULL/7/0/2"),
                run("SELECT SUM(px) AS s, AVG(px) AS a, MIN(venue) AS m, MAX(qty) AS x, COUNT(px) AS c, COUNT(*) AS n "
                        + "FROM s WHERE ts = 2 OR ts = 4 GROUP BY TUMBLE(10ms)"));
        runWith("SELECT SUM(px) AS s, COUNT(px) AS c, COUNT(*) AS n, SUM(ts) AS t FROM s GROUP BY TUMBLE(10ms)", q -> {
            assertTrue(q.outputSchema().isNullable(0));
            assertFalse(q.outputSchema().isNullable(1));
            assertFalse(q.outputSchema().isNullable(2));
            assertFalse(q.outputSchema().isNullable(3));
        });
    }

    @Test
    void nullsInAGroupingKeyFormOneGroup() {
        assertEquals(List.of("true/2/40.0/2", "false/1/NULL/0", "NULL/2/20.0/1"),
                run("SELECT flag, COUNT(*) AS n, SUM(px) AS sp, COUNT(px) AS cp FROM s GROUP BY flag, TUMBLE(10ms)"));
        assertEquals(List.of("X/2", "NULL/2", "Y/1"),
                run("SELECT venue, COUNT(*) AS n FROM s GROUP BY venue, TUMBLE(10ms)"));
    }

    @Test
    void groupingBySeveralKeysTreatsANullAsOneValue() {
        assertEquals(List.of("X/true/2", "NULL/false/1", "Y/NULL/1", "NULL/NULL/1"),
                run("SELECT venue, flag, COUNT(*) AS n FROM s GROUP BY venue, flag, TUMBLE(10ms)"));
    }

    @Test
    void sessionAndHoppingWindowsSkipNullsToo() {
        assertEquals(List.of("60.0/3"), run("SELECT SUM(px) AS s, COUNT(px) AS c FROM s GROUP BY SESSION(10ms)"));
        List<String> hop = run("SELECT SUM(px) AS s, window_start FROM s GROUP BY HOP(4ms, 2ms)");
        assertEquals(List.of("10.0/-2", "30.0/0", "50.0/2", "30.0/4"), hop);
    }

    @Test
    void computedKeysAndArgumentsPropagateNulls() {
        // Rows 2 and 4 both have px * 2 = NULL, so they are one group.
        assertEquals(List.of("20.0/1", "NULL/2", "40.0/1", "60.0/1"),
                run("SELECT px * 2 AS d, COUNT(*) AS n FROM s GROUP BY px * 2, TUMBLE(10ms)"));
        assertEquals(List.of("60.0/3"),
                run("SELECT SUM(px + 0) AS s, COUNT(px + 0) AS c FROM s GROUP BY TUMBLE(10ms)"));
    }

    // ---- joins ----

    @Test
    void aNullJoinKeyMatchesNothingNotEvenAnotherNull() {
        List<String> rows = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("l", L.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.register(StreamDef.of("r", R.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query(
                    "SELECT l.v, r.w, l.k AS lk, r.k AS rk FROM l JOIN r ON l.k = r.k WITHIN 10ms");
            List<SqlType> types = q.outputTypes();
            q.onRow(row -> {
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < types.size(); c++) {
                    sb.append(c > 0 ? "/" : "").append(cell(row, c, types.get(c)));
                }
                rows.add(sb.toString());
            });
            assertTrue(q.outputSchema().isNullable(2));
            RecordWriter<L> lw = engine.writer("l", L.class);
            RecordWriter<R> rw = engine.writer("r", R.class);
            lw.append(new L(1, 1, "a", null));
            lw.append(new L(2, null, "b", null));
            lw.append(new L(3, 3, "c", null));
            rw.append(new R(1, 1, "x", null));
            rw.append(new R(2, null, "y", null));
            rw.append(new R(3, 4, "z", null));
        }
        assertEquals(List.of("a/x/1/1"), rows);
    }

    @Test
    void nullableColumnsOfJoinedRowsKeepTheirNullsAndTheirValues() {
        List<String> rows = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("l", L.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.register(StreamDef.of("r", R.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query("SELECT l.v, l.note, r.amt FROM l JOIN r ON l.k = r.k WITHIN 10ms");
            List<SqlType> types = q.outputTypes();
            q.onRow(row -> {
                StringBuilder sb = new StringBuilder();
                for (int c = 0; c < types.size(); c++) {
                    sb.append(c > 0 ? "/" : "").append(cell(row, c, types.get(c)));
                }
                rows.add(sb.toString());
            });
            RecordWriter<L> lw = engine.writer("l", L.class);
            RecordWriter<R> rw = engine.writer("r", R.class);
            lw.append(new L(1, 1, "a", null));
            lw.append(new L(2, 2, "b", "n2"));
            lw.append(new L(3, 3, "c", null));
            rw.append(new R(1, 1, "x", 1.5));
            rw.append(new R(2, 2, "y", null));
            rw.append(new R(3, 3, "z", 3.5));
        }
        assertEquals(List.of("a/NULL/1.5", "b/n2/NULL", "c/NULL/3.5"), rows);
    }
}
