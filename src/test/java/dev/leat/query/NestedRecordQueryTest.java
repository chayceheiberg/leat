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

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A stream whose record has nested records, queried through the flattened column names. The names
 * are quoted here because the dotted path syntax comes later; a quoted name is one column.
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
}
