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

import static dev.leat.query.QueryTestSupport.run;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/**
 * Plain SELECT statements over one stream, no windows. Each expected result is worked out by hand
 * from the data below; the last test checks random filters against a plain Java loop.
 *
 * <pre>
 *  ts  symbol  price  qty  buy
 *   1  ACME    10.0   100  true
 *   2  ZED     20.5    50  false
 *   3  ACME    11.0   200  false
 *   4  ZED     19.5     0  true
 *   5  ACME    12.5    75  true
 *   6  BOB      8.0   300  false
 * </pre>
 *
 * Rows come out in event-time order, one result row per input row that passes WHERE.
 */
class SimpleSelectTest {

    record Trade(long ts, String symbol, double price, int qty, boolean buy) {}

    private static final List<Trade> TRADES = List.of(
            new Trade(1, "ACME", 10.0, 100, true),
            new Trade(2, "ZED", 20.5, 50, false),
            new Trade(3, "ACME", 11.0, 200, false),
            new Trade(4, "ZED", 19.5, 0, true),
            new Trade(5, "ACME", 12.5, 75, true),
            new Trade(6, "BOB", 8.0, 300, false));

    private static List<String> q(String sql) {
        return run("Input1", Trade.class, TRADES, sql);
    }

    @Test
    void starReturnsEveryColumnInSchemaOrder() {
        assertEquals(List.of(
                "1/ACME/10.0/100/true", "2/ZED/20.5/50/false", "3/ACME/11.0/200/false",
                "4/ZED/19.5/0/true", "5/ACME/12.5/75/true", "6/BOB/8.0/300/false"), q("SELECT * FROM Input1"));
    }

    @Test
    void columnsComeOutInTheOrderWritten() {
        assertEquals(List.of("ACME", "ZED", "ACME", "ZED", "ACME", "BOB"), q("SELECT symbol FROM Input1"));
        assertEquals(List.of("100/ACME", "50/ZED", "200/ACME", "0/ZED", "75/ACME", "300/BOB"),
                q("SELECT qty, symbol FROM Input1"));
        assertEquals(List.of("ACME/ACME", "ZED/ZED", "ACME/ACME", "ZED/ZED", "ACME/ACME", "BOB/BOB"),
                q("SELECT symbol, symbol AS again FROM Input1"));
    }

    @Test
    void aliasesNameTheOutputColumns() throws Exception {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("Input1", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery query = engine.query("SELECT symbol AS s, price p, qty * 2 AS twice, qty FROM Input1");
            query.onRow(r -> { });
            var schema = query.outputSchema();
            assertEquals(List.of("s", "p", "twice", "qty"),
                    List.of(schema.name(0), schema.name(1), schema.name(2), schema.name(3)));
        }
    }

    @Test
    void comparisonsFilterRows() {
        assertEquals(List.of("ZED", "ACME", "ZED", "ACME"), q("SELECT symbol FROM Input1 WHERE price > 10"));
        assertEquals(List.of("ACME", "ACME", "ZED", "ACME"), q("SELECT symbol FROM Input1 WHERE price >= 10 AND price < 20"));
        assertEquals(List.of("ZED"), q("SELECT symbol FROM Input1 WHERE qty = 0"));
        assertEquals(List.of("ZED", "ACME", "ZED", "ACME", "BOB"), q("SELECT symbol FROM Input1 WHERE price <> 10"));
        assertEquals(List.of("BOB"), q("SELECT symbol FROM Input1 WHERE price = 8"));
        assertEquals(List.of("ACME", "ZED", "BOB"), q("SELECT symbol FROM Input1 WHERE qty <> 200 AND qty <> 75 AND qty <> 0"));
        assertEquals(List.of("ACME", "ZED", "ACME", "ZED", "BOB"), q("SELECT symbol FROM Input1 WHERE buy = buy AND qty <> 75"));
        assertEquals(List.of("ACME", "ACME"), q("SELECT symbol FROM Input1 WHERE buy = TRUE AND qty <> 0"));
        assertEquals(List.of("ZED", "ZED", "BOB"), q("SELECT symbol FROM Input1 WHERE symbol <> 'ACME'"));
        assertEquals(List.of("ZED", "ZED", "BOB"), q("SELECT symbol FROM Input1 WHERE symbol >= 'B' AND symbol <> 'ACME'"));
        assertEquals(List.of("ACME", "ACME", "ACME"), q("SELECT symbol FROM Input1 WHERE symbol < 'B'"));
    }

    @Test
    void booleanLogicInWhere() {
        assertEquals(List.of("100", "0", "75"), q("SELECT qty FROM Input1 WHERE buy"));
        assertEquals(List.of("50", "200", "300"), q("SELECT qty FROM Input1 WHERE NOT buy"));
        assertEquals(List.of("100", "75"), q("SELECT qty FROM Input1 WHERE buy AND symbol = 'ACME'"));
        // OR binds looser than AND: (not buy AND price > 15) OR qty = 0  ->  rows 2 and 4
        assertEquals(List.of("50", "0"), q("SELECT qty FROM Input1 WHERE NOT buy AND price > 15 OR qty = 0"));
        // parentheses change the grouping: not buy AND (price > 15 OR qty = 0)  ->  row 2 only
        assertEquals(List.of("50"), q("SELECT qty FROM Input1 WHERE NOT buy AND (price > 15 OR qty = 0)"));
        assertEquals(List.of("50", "200", "300"), q("SELECT qty FROM Input1 WHERE NOT buy OR price < 9"));
    }

    @Test
    void betweenIsInclusiveAtBothEnds() {
        assertEquals(List.of("100", "50", "200", "75"), q("SELECT qty FROM Input1 WHERE qty BETWEEN 50 AND 200"));
        assertEquals(List.of("100"), q("SELECT qty FROM Input1 WHERE qty BETWEEN 100 AND 100"));
        assertEquals(List.of("ZED", "ACME"), q("SELECT symbol FROM Input1 WHERE symbol BETWEEN 'ACME' AND 'B' AND qty = 200 OR qty = 50"));
    }

    @Test
    void constantConditionsKeepEverythingOrNothing() {
        assertEquals(6, q("SELECT * FROM Input1 WHERE TRUE").size());
        assertEquals(List.of(), q("SELECT * FROM Input1 WHERE 1 = 2"));
        assertEquals(List.of(), q("SELECT * FROM Input1 WHERE FALSE"));
        assertEquals(6, q("SELECT * FROM Input1 WHERE 1 < 2").size());
    }

    @Test
    void arithmeticFollowsTheTypeRules() {
        assertEquals(List.of("1000.0", "1025.0", "2200.0", "0.0", "937.5", "2400.0"), q("SELECT price * qty FROM Input1"));
        assertEquals(List.of("33", "16", "66", "0", "25", "100"), q("SELECT qty / 3 FROM Input1"));
        assertEquals(List.of("2", "1", "4", "0", "5", "6"), q("SELECT qty % 7 FROM Input1"));
        assertEquals(List.of("50.0", "25.0", "100.0", "0.0", "37.5", "150.0"), q("SELECT qty / 2.0 FROM Input1"));
        assertEquals(List.of("-100", "-50", "-200", "0", "-75", "-300"), q("SELECT -qty FROM Input1"));
        assertEquals(List.of("11.0", "21.5", "12.0", "20.5", "13.5", "9.0"), q("SELECT price + 1 FROM Input1"));
    }

    @Test
    void negationAndAbsKeepTheirType() {
        assertEquals(List.of("-10.0", "-20.5", "-11.0", "-19.5", "-12.5", "-8.0"), q("SELECT -price FROM Input1"));
        assertEquals(List.of("5.0", "5.5", "4.0", "4.5", "2.5", "7.0"), q("SELECT ABS(price - 15) FROM Input1"));
        assertEquals(List.of("0", "50", "100", "100", "25", "200"), q("SELECT ABS(qty - 100) FROM Input1"));
        assertEquals(List.of("10.0", "20.5", "11.0", "19.5", "12.5", "8.0"), q("SELECT ABS(-price) FROM Input1"));
    }

    @Test
    void precedenceAndParentheses() {
        assertEquals(List.of("106", "56", "206", "6", "81", "306"), q("SELECT qty + 2 * 3 FROM Input1"));
        assertEquals(List.of("306", "156", "606", "6", "231", "906"), q("SELECT (qty + 2) * 3 FROM Input1"));
        assertEquals(List.of("5", "5", "5", "5", "5", "5"), q("SELECT 10 - 2 - 3 FROM Input1"));
        assertEquals(List.of("-99", "-49", "-199", "1", "-74", "-299"), q("SELECT -qty + 1 FROM Input1"));
        assertEquals(List.of("-98", "-48", "-198", "2", "-73", "-298"), q("SELECT 1 - qty + 1 FROM Input1"));
    }

    @Test
    void literalsRepeatOnEveryRow() {
        List<String> rows = q("SELECT 7, 2.5, 'hi', TRUE FROM Input1 WHERE qty = 100");
        assertEquals(List.of("7/2.5/hi/true"), rows);
        assertEquals(6, q("SELECT 1 FROM Input1").size());
    }

    @Test
    void expressionsCanBeUsedInWhereAndSelectTogether() {
        // (price*qty > 900 AND buy) OR (qty > 150 AND price*qty > 2000): rows 1 (1000, buy), 3 (2200), 5 (937.5, buy), 6 (2400)
        assertEquals(List.of("1000.0", "2200.0", "937.5", "2400.0"),
                q("SELECT price * qty FROM Input1 WHERE price * qty > 900 AND buy OR qty > 150 AND price * qty > 2000"));
    }

    @Test
    void keywordsAreCaseInsensitiveAndASemicolonMayEnd() {
        assertEquals(List.of("ACME", "BOB"), q("select symbol from Input1 where qty > 100 and symbol <> 'ZED' ;"));
        assertEquals(List.of("ACME", "BOB"), q("sElEcT symbol FrOm Input1 WhErE qty > 100;"));
    }

    @Test
    void columnsMayBeQualifiedByTheStreamOrAnAlias() {
        assertEquals(q("SELECT symbol FROM Input1"), q("SELECT Input1.symbol FROM Input1"));
        assertEquals(q("SELECT symbol FROM Input1"), q("SELECT x.symbol FROM Input1 AS x"));
        assertEquals(q("SELECT symbol FROM Input1"), q("SELECT x.symbol FROM Input1 x WHERE x.qty >= 0"));
    }

    /** Returns the error code {@code sql} fails with over {@code Input1}, or "none" if it compiles. */
    private static String code(String sql) {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("Input1", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.query(sql).onRow(r -> { });
            return "none";
        } catch (SqlSyntaxException e) {
            return e.code();
        } catch (QueryException e) {
            return e.code();
        }
    }

    @Test
    void anAliasedInputBehavesLikeTheUnaliasedOne() {
        assertEquals(q("SELECT * FROM Input1"), q("SELECT * FROM Input1 AS x"));
        assertEquals(q("SELECT symbol, qty FROM Input1"), q("SELECT symbol, qty FROM Input1 AS x"));
        assertEquals(q("SELECT symbol, qty FROM Input1"), q("SELECT x.symbol, x.qty FROM Input1 x"));
        assertEquals(List.of("1000.0/ACME", "2200.0/ACME", "937.5/ACME"),
                q("SELECT x.price * x.qty, x.symbol FROM Input1 AS x WHERE x.price * x.qty > 900 AND x.buy "
                        + "OR x.symbol = 'ACME' AND x.qty = 200"));
        // qualified and unqualified names mix freely
        assertEquals(List.of("ACME", "ZED", "ACME"), q("SELECT x.symbol FROM Input1 AS x WHERE qty < 150 AND x.buy AND price > 9"));
    }

    @Test
    void anAliasReplacesTheStreamNameAsQualifier() {
        assertEquals("none", code("SELECT x.symbol FROM Input1 AS x"));
        assertEquals("E102", code("SELECT Input1.symbol FROM Input1 AS x"));
        assertEquals("E102", code("SELECT symbol FROM Input1 AS x WHERE Input1.qty > 1"));
        assertEquals("E102", code("SELECT y.symbol FROM Input1 AS x"));
        assertEquals("E102", code("SELECT x.nope FROM Input1 AS x"));
    }

    @Test
    void aliasesAreCaseSensitiveLikeOtherIdentifiers() {
        assertEquals("E102", code("SELECT X.symbol FROM Input1 AS x"));
        assertEquals("none", code("SELECT X.symbol FROM Input1 AS X"));
        assertEquals("none", code("SELECT x.symbol, X.qty FROM Input1 AS x JOIN Input1 AS X ON x.symbol = X.symbol WITHIN 1ms"));
        assertEquals("E101", code("SELECT symbol FROM input1"));
    }

    @Test
    void anAliasMayShareANameWithAColumn() {
        assertEquals(q("SELECT symbol FROM Input1"), q("SELECT symbol FROM Input1 AS symbol"));
        assertEquals(q("SELECT symbol FROM Input1"), q("SELECT symbol.symbol FROM Input1 AS symbol"));
        assertEquals(q("SELECT qty FROM Input1"), q("SELECT price.qty FROM Input1 AS price"));
    }

    @Test
    void anAliasMayNotBeAReservedWord() {
        assertEquals("E001", code("SELECT symbol FROM Input1 AS select"));
    }

    /** Random filters over random data, checked against a Java loop. */
    @Test
    void randomFiltersMatchAPlainLoop() {
        record Cond(String sql, Predicate<Trade> test) {}
        List<Cond> atoms = List.of(
                new Cond("price > 10", t -> t.price() > 10),
                new Cond("price <= 15.5", t -> t.price() <= 15.5),
                new Cond("qty >= 50", t -> t.qty() >= 50),
                new Cond("qty % 3 = 0", t -> t.qty() % 3 == 0),
                new Cond("buy", Trade::buy),
                new Cond("symbol = 'ACME'", t -> t.symbol().equals("ACME")),
                new Cond("symbol < 'M'", t -> t.symbol().compareTo("M") < 0),
                new Cond("price * qty > 500", t -> t.price() * t.qty() > 500),
                new Cond("qty BETWEEN 20 AND 80", t -> t.qty() >= 20 && t.qty() <= 80));
        String[] symbols = {"ACME", "ZED", "BOB", "MIKE"};
        Random random = new Random(42);
        for (int round = 0; round < 40; round++) {
            List<Trade> data = new ArrayList<>();
            for (int i = 1; i <= 60; i++) {
                data.add(new Trade(i, symbols[random.nextInt(symbols.length)],
                        random.nextInt(400) / 10.0, random.nextInt(120), random.nextBoolean()));
            }
            Cond a = atoms.get(random.nextInt(atoms.size()));
            Cond b = atoms.get(random.nextInt(atoms.size()));
            Cond c = atoms.get(random.nextInt(atoms.size()));
            String sql = "SELECT ts, qty * 2 AS twice FROM Input1 WHERE (" + a.sql() + " OR NOT (" + b.sql() + ")) AND "
                    + c.sql();
            List<String> expected = data.stream()
                    .filter(t -> (a.test().test(t) || !b.test().test(t)) && c.test().test(t))
                    .map(t -> t.ts() + "/" + t.qty() * 2).toList();
            assertEquals(expected, run("Input1", Trade.class, data, sql), sql);
        }
    }
}
