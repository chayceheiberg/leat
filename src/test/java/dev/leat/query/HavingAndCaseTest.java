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

import static dev.leat.query.QueryTestSupport.errorCode;
import static dev.leat.query.QueryTestSupport.run;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** {@code HAVING} and {@code CASE}, with expected results worked out by hand from the rows below. */
class HavingAndCaseTest {

    record Order(long ts, String item, int qty, int parts, Double price, boolean rush) {}

    private static final List<Order> ORDERS = List.of(
            new Order(1, "nut", 5, 1, 2.0, true),
            new Order(2, "nut", 7, 0, null, false),
            new Order(3, "bolt", 4, 2, 1.5, false),
            new Order(4, "cog", 9, 0, 3.0, true),
            new Order(11, "nut", 1, 1, 1.0, false),
            new Order(12, "bolt", 20, 4, null, true));

    private static List<String> orders(String sql) {
        return run(Order.class, ORDERS, sql);
    }

    private static List<String> sorted(String sql) {
        return orders(sql).stream().sorted().toList();
    }

    private static String code(String sql) {
        return errorCode(Order.class, sql);
    }

    // ---- HAVING ----

    @Test
    void havingKeepsTheGroupsItIsTrueFor() {
        assertEquals(List.of("bolt/20/10", "nut/12/0"),
                sorted("SELECT item, SUM(qty), window_start FROM t GROUP BY item, TUMBLE(10ms) HAVING SUM(qty) > 10"));
    }

    @Test
    void havingCanUseAnAggregateThatIsNotSelected() {
        assertEquals(List.of("nut"), orders("SELECT item FROM t GROUP BY item, TUMBLE(10ms) HAVING COUNT(*) = 2"));
    }

    @Test
    void havingCanUseKeysAndWindowBounds() {
        assertEquals(List.of("nut/1"), orders("SELECT t.item, COUNT(*) FROM t GROUP BY item, TUMBLE(10ms) "
                + "HAVING window_start >= window_end - 10ms AND item = 'nut' AND COUNT(*) < 2"));
    }

    @Test
    void whereFiltersRowsBeforeHavingFiltersGroups() {
        assertEquals(List.of("cog/9"), orders("SELECT item, SUM(qty) FROM t WHERE qty < 20 AND qty <> 7 "
                + "GROUP BY item, TUMBLE(10ms) HAVING SUM(qty) > 5"));
    }

    @Test
    void havingDropsGroupsWhereItIsNull() {
        // In the window at 10, bolt has only a null price, so its MAX is null.
        assertEquals(List.of("nut"), orders(
                "SELECT item FROM t WHERE ts > 10 GROUP BY item, TUMBLE(10ms) HAVING MAX(price) < 100"));
        assertEquals(List.of("bolt"), orders(
                "SELECT item FROM t WHERE ts > 10 GROUP BY item, TUMBLE(10ms) HAVING MAX(price) IS NULL"));
        assertEquals(List.of(), orders("SELECT item FROM t GROUP BY item, TUMBLE(10ms) HAVING NULL"));
    }

    @Test
    void havingWorksWithEveryWindow() {
        assertEquals(List.of("nut/3"),
                orders("SELECT item, COUNT(*) FROM t GROUP BY item, SESSION(20ms) HAVING COUNT(*) > 2"));
        assertEquals(List.of("bolt/24", "bolt/24"), orders(
                "SELECT item, SUM(qty) FROM t GROUP BY item, HOP(20ms, 5ms) HAVING SUM(qty) > 20"));
    }

    @Test
    void theSelectListIsNotComputedForDroppedGroups() {
        // cog has no parts at all, so the division would fail for it.
        assertEquals(List.of("bolt/2", "bolt/5", "nut/1", "nut/12"), sorted(
                "SELECT item, SUM(qty) / SUM(parts) FROM t GROUP BY item, TUMBLE(10ms) HAVING SUM(parts) <> 0"));
    }

    @Test
    void aGroupHavingFailsOnIsABadRow() {
        List<String> rows = new ArrayList<>();
        List<String> bad = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("t", Order.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.query("SELECT item FROM t WHERE ts < 10 GROUP BY item, TUMBLE(10ms) HAVING SUM(qty) / SUM(parts) > 5")
                    .onRow(row -> rows.add(row.getString("item")))
                    .onBadRow(b -> bad.add(b.values().toString()));
            var writer = engine.writer("t", Order.class);
            ORDERS.forEach(writer::append);
        }
        assertEquals(List.of("nut"), rows);
        assertEquals(List.of("{item=cog, window_start=0, window_end=10}"), bad);
    }

    @Test
    void havingErrors() {
        assertEquals("E105", code("SELECT item FROM t GROUP BY item, TUMBLE(1s) HAVING COUNT(*)"));
        assertEquals("E106", code("SELECT item FROM t GROUP BY item, TUMBLE(1s) HAVING qty > 1"));
        assertEquals("E102", code("SELECT item, COUNT(*) AS n FROM t GROUP BY item, TUMBLE(1s) HAVING n > 1"));
        assertEquals("E103", code("SELECT item FROM t GROUP BY item, TUMBLE(1s) HAVING SUM(COUNT(*)) > 1"));
        assertEquals("E103", code("SELECT item FROM t HAVING item = 'nut'"));
    }

    // ---- CASE ----

    @Test
    void theFirstTrueBranchWins() {
        assertEquals(List.of("some", "some", "few", "some", "few", "many"), orders(
                "SELECT CASE WHEN qty >= 10 THEN 'many' WHEN qty >= 5 THEN 'some' ELSE 'few' END FROM t"));
    }

    @Test
    void withoutElseTheResultIsNull() {
        assertEquals(List.of("NULL", "NULL", "NULL", "NULL", "NULL", "20"),
                orders("SELECT CASE WHEN qty > 10 THEN qty END FROM t"));
    }

    @Test
    void aNullConditionIsNotTrue() {
        assertEquals(List.of("yes", "no", "no", "yes", "no", "no"),
                orders("SELECT CASE WHEN price >= 2 THEN 'yes' ELSE 'no' END FROM t"));
        assertEquals(List.of("no"), run(Order.class, ORDERS.subList(0, 1),
                "SELECT CASE WHEN NULL THEN 'yes' ELSE 'no' END FROM t"));
    }

    @Test
    void anOperandIsComparedWithEachValue() {
        assertEquals(List.of("1", "1", "2", "0", "1", "2"),
                orders("SELECT CASE item WHEN 'nut' THEN 1 WHEN 'bolt' THEN 2 ELSE 0 END FROM t"));
        assertEquals(List.of("other", "other"), run(Order.class, ORDERS.subList(1, 3),
                "SELECT CASE price WHEN NULL THEN 'null' WHEN 2 THEN 'two' ELSE 'other' END FROM t"),
                "null = NULL is not true, so a null needs IS NULL");
    }

    @Test
    void onlyTheChosenBranchIsComputed() {
        assertEquals(List.of("5", "-1", "2", "-1", "1", "5"),
                orders("SELECT CASE WHEN parts = 0 THEN -1 ELSE qty / parts END FROM t"));
        assertEquals(List.of("5", "0", "2", "0", "1", "5"),
                orders("SELECT CASE WHEN parts = 0 THEN 0 WHEN qty / parts > 0 THEN qty / parts END FROM t"),
                "conditions after the first true one are not computed either");
    }

    @Test
    void resultsWidenToOneType() {
        List<Order> two = List.of(ORDERS.get(0), ORDERS.get(1));
        assertEquals(List.of("2.0", "7.0"), run(Order.class, two, "SELECT CASE WHEN rush THEN price ELSE qty END FROM t"));
        assertEquals(List.of("5", "2"), run(Order.class, two, "SELECT CASE WHEN rush THEN qty ELSE ts END FROM t"));
        assertEquals(List.of("true", "NULL"), run(Order.class, two, "SELECT CASE WHEN rush THEN TRUE ELSE NULL END FROM t"));
        assertEquals(List.of("5.5", "8.5"),
                run(Order.class, two, "SELECT CASE WHEN rush THEN qty ELSE qty + 1 END + 0.5 FROM t"));
    }

    @Test
    void caseWorksInWhereAndInsideItself() {
        assertEquals(List.of("1", "4", "12"), orders("SELECT ts FROM t WHERE CASE WHEN rush THEN TRUE ELSE FALSE END"));
        assertEquals(List.of("a", "b"), run(Order.class, ORDERS.subList(0, 2),
                "SELECT CASE WHEN item = 'nut' THEN CASE WHEN rush THEN 'a' ELSE 'b' END ELSE 'c' END FROM t"));
    }

    @Test
    void caseInsideAndAroundAggregates() {
        assertEquals(List.of("bolt/0/0/small", "bolt/20/1/big", "cog/9/1/small", "nut/0/0/small", "nut/5/1/big"), sorted(
                "SELECT item, SUM(CASE WHEN rush THEN qty ELSE 0 END), COUNT(CASE WHEN rush THEN 1 END), "
                        + "CASE WHEN SUM(qty) > 10 THEN 'big' ELSE 'small' END FROM t GROUP BY item, TUMBLE(10ms)"));
        assertEquals(List.of("one", "two"), sorted("SELECT CASE COUNT(*) WHEN 1 THEN 'one' WHEN 2 THEN 'two' "
                + "ELSE item END FROM t WHERE item <> 'cog' AND ts <> 12 AND ts <> 11 GROUP BY item, TUMBLE(10ms)"));
    }

    @Test
    void caseCanBeAGroupKey() {
        String size = "CASE WHEN qty > 6 THEN 'large' ELSE 'small' END";
        assertEquals(List.of("large/1", "large/2", "small/1", "small/2"),
                sorted("SELECT " + size + ", COUNT(*) FROM t GROUP BY " + size + ", TUMBLE(10ms)"));
    }

    @Test
    void caseErrors() {
        assertEquals("E105", code("SELECT CASE WHEN qty THEN 1 END FROM t"));
        assertEquals("E105", code("SELECT CASE qty WHEN 'x' THEN 1 END FROM t"));
        assertEquals("E105", code("SELECT CASE WHEN rush THEN 1 ELSE 'x' END FROM t"));
        assertEquals("E113", code("SELECT CASE WHEN rush THEN NULL END FROM t"));
        assertEquals("E106", code("SELECT CASE WHEN rush THEN 1 END, COUNT(*) FROM t GROUP BY TUMBLE(1s)"));
        assertEquals("E103", code("SELECT CASE WHEN COUNT(*) > 1 THEN 1 END FROM t"));
    }

    // ---- against a plain loop ----

    @Test
    void randomGroupsMatchAPlainLoop() {
        Random random = new Random(11);
        String[] items = {"nut", "bolt", "cog"};
        for (int round = 0; round < 40; round++) {
            List<Order> data = new ArrayList<>();
            TreeMap<String, int[]> groups = new TreeMap<>();
            for (int i = 0; i < 200; i++) {
                Order o = new Order(i, items[random.nextInt(3)], random.nextInt(10), 1, null, random.nextBoolean());
                data.add(o);
                int[] g = groups.computeIfAbsent(o.item() + "/" + i / 20 * 20, k -> new int[2]);
                g[0] += o.rush() ? o.qty() : -1;
                g[1]++;
            }
            int least = random.nextInt(10);
            List<String> expected = groups.entrySet().stream().filter(e -> e.getValue()[1] >= least)
                    .map(e -> e.getKey() + "/" + e.getValue()[0]).sorted().toList();
            assertEquals(expected, run(Order.class, data, "SELECT item, window_start, "
                    + "SUM(CASE WHEN rush THEN qty ELSE -1 END) FROM t GROUP BY item, TUMBLE(20ms) HAVING COUNT(*) >= "
                    + least).stream().sorted().toList());
        }
    }
}
