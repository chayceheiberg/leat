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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/**
 * A stream whose record has nested records, queried through its flattened columns: first by quoted
 * name, which is one identifier, and then by dotted path.
 */
class NestedRecordQueryTest {

    record Venue(String name, String country) {}

    record Trade(long ts, String symbol, Venue venue, double price) {}

    private static final List<Trade> TRADES = List.of(
            new Trade(1, "A", new Venue("NYSE", "US"), 10),
            new Trade(2, "B", new Venue("LSE", "UK"), 20),
            new Trade(3, "A", null, 30),
            new Trade(4, "B", new Venue("NASDAQ", "US"), 40));

    @Test
    void aNestedColumnCanBeSelected() {
        assertEquals(List.of("NYSE/10.0", "LSE/20.0", "NULL/30.0", "NASDAQ/40.0"),
                run(Trade.class, TRADES, "SELECT \"venue.name\", price FROM t"));
    }

    @Test
    void aNestedColumnCanBeFilteredOn() {
        assertEquals(List.of("A/10.0", "B/40.0"),
                run(Trade.class, TRADES, "SELECT symbol, price FROM t WHERE \"venue.country\" = 'US'"));
    }

    @Test
    void aNullRecordGivesNullsSoItNeverMatchesAComparison() {
        assertEquals(List.of("3"), run(Trade.class, TRADES, "SELECT ts FROM t WHERE \"venue.name\" IS NULL"));
        assertEquals(List.of("1", "2", "4"), run(Trade.class, TRADES, "SELECT ts FROM t WHERE \"venue.name\" IS NOT NULL"));
        assertEquals(List.of("1", "4"), run(Trade.class, TRADES, "SELECT ts FROM t WHERE \"venue.country\" <> 'UK'"),
                "unknown is not true, so the null record's row is dropped");
    }

    @Test
    void aNestedColumnCanBeCoalesced() {
        assertEquals(List.of("NYSE", "LSE", "none", "NASDAQ"),
                run(Trade.class, TRADES, "SELECT COALESCE(\"venue.name\", 'none') FROM t"));
    }

    @Test
    void selectStarListsTheFlattenedColumns() {
        assertEquals(List.of("1/A/NYSE/US/10.0", "3/A/NULL/NULL/30.0"),
                run(Trade.class, List.of(TRADES.get(0), TRADES.get(2)), "SELECT * FROM t"));
    }

    @Test
    void nestedColumnsCanBeGroupKeysAndAggregated() {
        assertEquals(List.of("US/2/50.0"),
                run(Trade.class, List.of(TRADES.get(0), TRADES.get(3)),
                        "SELECT \"venue.country\", COUNT(*), SUM(price) FROM t GROUP BY \"venue.country\", TUMBLE(10ms)"));
    }

    @Test
    void aNullRecordFormsItsOwnGroupOfNulls() {
        assertEquals(List.of("US/1", "UK/1", "NULL/1"),
                run(Trade.class, TRADES.subList(0, 3),
                        "SELECT \"venue.country\", COUNT(*) FROM t GROUP BY \"venue.country\", TUMBLE(10ms)"));
    }

    @Test
    void aNestedLeafCanBeTheEventTimeColumn() {
        record Meta(long ts) {}
        record Event(@dev.leat.batch.NonNull Meta meta, String what) {}
        StreamDef def = StreamDef.of("t", Event.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("meta.ts");
        assertEquals(List.of("a", "b"),
                run(def, Event.class, List.of(new Event(new Meta(1), "a"), new Event(new Meta(2), "b")),
                        "SELECT what FROM t"));
    }

    // ---- dotted paths ----

    record Address(String city, int floor) {}

    record Site(String name, Address address) {}

    record Visit(long ts, Site site, double fee) {}

    private static final List<Visit> VISITS = List.of(
            new Visit(1, new Site("HQ", new Address("Oslo", 3)), 10),
            new Visit(2, new Site("Lab", null), 20),
            new Visit(3, null, 30),
            new Visit(4, new Site("Shop", new Address("Rome", 1)), 40));

    private static List<String> names(Class<? extends Record> type, String sql) {
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("t", type, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query(sql);
            q.onRow(row -> { });
            return q.outputNames();
        }
    }

    private static String message(Class<? extends Record> type, String sql) {
        return assertThrows(QueryException.class, () -> names(type, sql)).getMessage();
    }

    @Test
    void aPathAndAQuotedNameAreTheSameColumn() {
        assertEquals(List.of("NYSE/NYSE/NYSE/NYSE"), run(Trade.class, TRADES.subList(0, 1),
                "SELECT venue.name AS a, t.venue.name AS b, \"venue.name\" AS c, t.\"venue.name\" AS d FROM t"));
        assertEquals(List.of("NYSE/1"), run(Trade.class, TRADES.subList(0, 1),
                "SELECT venue.name, COUNT(*) FROM t GROUP BY \"venue.name\", TUMBLE(10ms)"));
    }

    @Test
    void aPathCanBeSeveralRecordsDeep() {
        assertEquals(List.of("Oslo/4", "NULL/NULL", "NULL/NULL", "Rome/2"), run(Visit.class, VISITS,
                "SELECT site.address.city, t.site.address.floor + 1 FROM t"));
        assertEquals(List.of("2", "3"), run(Visit.class, VISITS, "SELECT ts FROM t WHERE site.address.city IS NULL"));
        assertEquals(List.of("HQ", "Lab", "none", "Shop"),
                run(Visit.class, VISITS, "SELECT COALESCE(site.name, 'none') FROM t"));
    }

    @Test
    void anUnaliasedPathIsNamedAfterTheColumn() {
        assertEquals(List.of("venue.name", "venue.country", "c", "col4"), names(Trade.class,
                "SELECT venue.name, t.venue.country, t.venue.country AS c, price + 1 FROM t"));
        assertEquals(List.of("venue.name", "window_start"), names(Trade.class,
                "SELECT t.venue.name, window_start FROM t GROUP BY venue.name, TUMBLE(1s)"));
    }

    @Test
    void everyAggregateReadsANestedColumn() {
        // Two floors, 3 and 1, are present; the other two rows have no address.
        assertEquals(List.of("2/4/2.0/1/3/Oslo/Rome"), run(Visit.class, VISITS,
                "SELECT COUNT(site.address.floor), SUM(site.address.floor), AVG(site.address.floor), "
                        + "MIN(site.address.floor), MAX(site.address.floor), MIN(site.address.city), "
                        + "MAX(site.address.city) FROM t GROUP BY TUMBLE(10ms)"));
    }

    @Test
    void anAliasWinsOverARecordOfTheSameName() {
        record Leaf(String symbol, String only) {}
        record Row2(long ts, String symbol, Leaf x) {}
        List<Row2> data = List.of(new Row2(1, "outer", new Leaf("inner", "o")));
        assertEquals(List.of("outer/inner"), run(Row2.class, data, "SELECT x.symbol AS a, x.x.symbol AS b FROM t AS x"));
        assertEquals("E102", errorCode(Row2.class, "SELECT x.only FROM t AS x"));
        assertEquals(List.of("o"), run(Row2.class, data, "SELECT \"x.only\" FROM t AS x"));
    }

    @Test
    void unknownPathsAreE102() {
        for (String path : List.of("venue.zip", "t.venue.zip", "nope.name", "venue.name.first", "price.x", "u.venue.name")) {
            assertEquals("E102", errorCode(Trade.class, "SELECT " + path + " FROM t"), path);
        }
        String message = message(Trade.class, "SELECT x.price FROM t");
        assertTrue(message.contains("'x' is not a table or alias"), message);
    }

    @Test
    void aRecordIsNotAValue() {
        for (String sql : List.of(
                "SELECT venue FROM t",
                "SELECT t.venue FROM t",
                "SELECT price FROM t WHERE venue = 'NYSE'",
                "SELECT venue IS NULL FROM t",
                "SELECT COUNT(*) FROM t GROUP BY venue, TUMBLE(1s)",
                "SELECT venue, COUNT(*) FROM t GROUP BY TUMBLE(1s)",
                "SELECT COUNT(venue) FROM t GROUP BY TUMBLE(1s)")) {
            assertEquals("E114", errorCode(Trade.class, sql), sql);
        }
        assertEquals("E114", errorCode(Visit.class, "SELECT site.address FROM t"));
        assertEquals("E114", errorCode(Trade.class, Trade.class,
                "SELECT t.price FROM t JOIN u ON t.venue = u.venue WITHIN 1s"));
        String message = message(Trade.class, "SELECT t.venue FROM t");
        assertTrue(message.contains("'t.venue' is a record") && message.contains("t.venue.name")
                && message.contains("t.venue.*"), message);
    }

    // ---- star forms ----

    @Test
    void aRecordStarListsTheFieldsInOrder() {
        assertEquals(List.of("venue.name", "venue.country"), names(Trade.class, "SELECT venue.* FROM t"));
        assertEquals(List.of("site.address.city", "site.address.floor"), names(Visit.class, "SELECT t.site.address.* FROM t"));
        assertEquals(List.of("site.name", "site.address.city", "site.address.floor"),
                names(Visit.class, "SELECT site.* FROM t"), "records inside the record are included");
        assertEquals(List.of("A/NYSE/US/20.0", "A/NULL/NULL/60.0"),
                run(Trade.class, List.of(TRADES.get(0), TRADES.get(2)), "SELECT symbol, venue.*, price * 2 FROM t"));
        assertEquals(List.of("symbol", "venue.name", "venue.country", "col4"),
                names(Trade.class, "SELECT symbol, venue.*, price * 2 FROM t"), "N counts output columns");
    }

    @Test
    void aRecordStarOnlyMatchesWholeSegments() {
        record Pair(int a, int b) {}
        record Two(long ts, Pair leg, Pair legs) {}
        assertEquals(List.of("leg.a", "leg.b"), names(Two.class, "SELECT leg.* FROM t"));
        assertEquals("E102", errorCode(Two.class, "SELECT le.* FROM t"));
    }

    @Test
    void aRecordStarInAWindowNeedsItsFieldsAsKeys() {
        assertEquals(List.of("NYSE/US/1"), run(Trade.class, TRADES.subList(0, 1),
                "SELECT venue.*, COUNT(*) FROM t GROUP BY venue.country, venue.name, TUMBLE(10ms)"));
        assertEquals("E106", errorCode(Trade.class,
                "SELECT venue.*, COUNT(*) FROM t GROUP BY venue.name, TUMBLE(10ms)"));
    }

    @Test
    void recordStarErrors() {
        assertEquals("E108", errorCode(Trade.class, "SELECT venue.*, venue.name FROM t"));
        assertEquals("none", errorCode(Trade.class, "SELECT venue.*, venue.name AS v FROM t"));
        assertEquals("E102", errorCode(Trade.class, "SELECT price.* FROM t"));
        assertEquals("E102", errorCode(Trade.class, "SELECT nope.* FROM t"));
        assertEquals("E102", errorCode(Trade.class, "SELECT t.nope.* FROM t"));
        assertEquals("E102", errorCode(Trade.class, "SELECT t.* FROM t"));
    }

    // ---- joins ----

    @Test
    void joinsUseNestedKeysAndNames() {
        List<String> rows = new ArrayList<>();
        List<String> names;
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("t", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.register(StreamDef.of("v", Visit.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query("SELECT symbol, site.address.city, v.site.name, t.venue.* FROM t JOIN v "
                    + "ON t.venue.name = v.site.name WITHIN 5ms WHERE venue.country = 'US'");
            names = q.outputNames();
            q.onRow(row -> rows.add(QueryTestSupport.text(row, q.outputTypes())));
            var trades = engine.writer("t", Trade.class);
            var visits = engine.writer("v", Visit.class);
            TRADES.forEach(trades::append);
            visits.append(new Visit(2, new Site("NYSE", new Address("New York", 1)), 1));
            visits.append(new Visit(3, new Site("LSE", new Address("London", 1)), 1));
            visits.append(new Visit(4, null, 1));
        }
        assertEquals(List.of("symbol", "site.address.city", "site.name", "venue.name", "venue.country"), names);
        assertEquals(List.of("A/New York/NYSE/NYSE/US"), rows, "a null record's key matches nothing");
    }

    @Test
    void inAJoinAPathInBothStreamsNeedsItsAlias() {
        String join = " FROM t JOIN u ON t.venue.name = u.venue.name WITHIN 1s";
        assertEquals("E102", errorCode(Trade.class, Trade.class, "SELECT venue.name" + join));
        assertEquals("E102", errorCode(Trade.class, Trade.class, "SELECT venue.*" + join));
        assertEquals("none", errorCode(Trade.class, Trade.class, "SELECT u.venue.*, t.price" + join));
        assertEquals("E108", errorCode(Trade.class, Trade.class, "SELECT u.venue.name, t.venue.name" + join));
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("t", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.register(StreamDef.of("u", Trade.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query("SELECT *" + join);
            q.onRow(row -> { });
            assertEquals(List.of("t.ts", "t.symbol", "t.venue.name", "t.venue.country", "t.price",
                    "u.ts", "u.symbol", "u.venue.name", "u.venue.country", "u.price"),
                    q.outputNames());
        }
    }

    // ---- event time ----

    @Test
    void useTimestampNamesANestedColumnInQuotes() {
        record Meta(long at) {}
        record Sure(long ts, @dev.leat.batch.NonNull Meta meta) {}
        record Unsure(long ts, Meta meta) {}
        assertEquals(List.of("50"), run(Sure.class, List.of(new Sure(1, new Meta(57))),
                "SELECT window_start FROM t USE TIMESTAMP \"meta.at\" GROUP BY TUMBLE(10ms)"));
        assertEquals("E110", errorCode(Unsure.class, "SELECT ts FROM t USE TIMESTAMP \"meta.at\""));
        assertEquals("E001", errorCode(Sure.class, "SELECT ts FROM t USE TIMESTAMP meta.at"));
    }

    // ---- against a plain loop ----

    @Test
    void randomFiltersOnNestedFieldsMatchAPlainLoop() {
        record Cond(String sql, Predicate<Visit> test) {}
        List<Cond> conds = List.of(
                new Cond("site.name = 'HQ'", v -> v.site() != null && "HQ".equals(v.site().name())),
                new Cond("t.site.address.floor > 2",
                        v -> v.site() != null && v.site().address() != null && v.site().address().floor() > 2),
                new Cond("site.address.city IS NULL",
                        v -> v.site() == null || v.site().address() == null || v.site().address().city() == null),
                new Cond("fee < 50", v -> v.fee() < 50));
        String[] texts = {"HQ", "Lab", null};
        Random random = new Random(7);
        for (int round = 0; round < 40; round++) {
            List<Visit> data = new ArrayList<>();
            for (int i = 1; i <= 60; i++) {
                Address address = random.nextInt(3) == 0 ? null : new Address(texts[random.nextInt(3)], random.nextInt(5));
                Site site = random.nextInt(4) == 0 ? null : new Site(texts[random.nextInt(3)], address);
                data.add(new Visit(i, site, random.nextInt(100)));
            }
            Cond a = conds.get(random.nextInt(conds.size()));
            Cond b = conds.get(random.nextInt(conds.size()));
            String sql = "SELECT ts, site.* FROM t WHERE " + a.sql() + " OR " + b.sql();
            List<String> expected = data.stream().filter(a.test().or(b.test())).map(v -> {
                Site s = v.site() == null ? new Site(null, null) : v.site();
                Address d = s.address();
                return (v.ts() + "/" + s.name() + "/" + (d == null ? "null/null" : d.city() + "/" + d.floor()))
                        .replace("null", "NULL");
            }).toList();
            assertEquals(expected, run(Visit.class, data, sql), sql);
        }
    }
}
