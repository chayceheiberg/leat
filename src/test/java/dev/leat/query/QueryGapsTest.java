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

import java.util.List;
import org.junit.jupiter.api.Test;

/** Query paths with unusual column types: long group keys, nullable long aggregates, odd timestamps, NULL arithmetic. */
class QueryGapsTest {

    record G(long ts, long k, Long ln, int i, double d, String s) {}

    private static List<String> sorted(List<String> rows) {
        return rows.stream().sorted().toList();
    }

    private static final List<G> DATA = List.of(
            new G(1000, 1, 5L, 1, 0.5, "a"),
            new G(2000, 1, 7L, 2, 0.5, "b"),
            new G(3000, 2, null, 3, 0.5, "c"));

    @Test
    void groupsByALongColumnAndAggregatesNullableLongs() {
        assertEquals(List.of("1/12/2/2/6", "2/NULL/1/0/6"), sorted(run(G.class, DATA,
                "SELECT k, SUM(ln) AS s, COUNT(i) AS c, COUNT(ln) AS cn, SUM(i) * 2 AS t FROM t GROUP BY k, TUMBLE(10s)")));
    }

    @Test
    void groupsByNullableLongKeyAndReadsWindowBounds() {
        List<G> data = List.of(new G(1000, 1, 5L, 1, 0, "a"), new G(2000, 1, null, 1, 0, "a"));
        assertEquals(List.of("5/1", "NULL/1"), sorted(run(G.class, data,
                "SELECT ln, COUNT(*) AS n FROM t GROUP BY ln, TUMBLE(10s)")));
        assertEquals(List.of("0/10000"),
                run(G.class, data, "SELECT window_start AS a, window_end AS b FROM t GROUP BY TUMBLE(10s)"));
    }

    @Test
    void theEventTimeColumnMustBeAnIntegerThatExists() {
        assertEquals("E110", errorCode(G.class, "SELECT s FROM t USE TIMESTAMP d"));
        assertEquals("E110", errorCode(G.class, "SELECT s FROM t USE TIMESTAMP s"));
        assertEquals("E110", errorCode(G.class, "SELECT s FROM t USE TIMESTAMP missing"));
        assertEquals("E110", errorCode(G.class, "SELECT s FROM t USE TIMESTAMP ln"));
        assertEquals("none", errorCode(G.class, "SELECT s FROM t USE TIMESTAMP i"));
    }

    @Test
    void durationsMustBePositiveEverywhere() {
        record U(long ts, long k) {}
        assertEquals("E107", errorCode(G.class, U.class, "SELECT t.s FROM t JOIN u ON t.k = u.k WITHIN 0s"));
    }

    @Test
    void joinsKeepEveryExtraCondition() {
        record U(long ts, long k, double d, int i) {}
        assertEquals("none", errorCode(G.class, U.class,
                "SELECT t.s FROM t JOIN u ON t.k = u.k AND t.d > u.d AND t.i > u.i AND u.i < 5 WITHIN 1s"));
    }

    @Test
    void aSingleAbsArgumentIsRequired() {
        assertEquals("E105", errorCode(G.class, "SELECT ABS(*) FROM t"));
        assertEquals("E105", errorCode(G.class, "SELECT ABS() FROM t"));
    }

    @Test
    void bareNullsInArithmeticAdoptTheOtherSideOrDefaultToLong() {
        assertEquals(List.of("NULL", "NULL", "NULL"), run(G.class, DATA, "SELECT NULL + 1 AS v FROM t"));
        assertEquals(List.of("NULL", "NULL", "NULL"), run(G.class, DATA, "SELECT d * NULL AS v FROM t"));
        assertEquals(List.of("NULL", "NULL", "NULL"), run(G.class, DATA, "SELECT NULL - NULL AS v FROM t"));
        assertEquals(List.of("NULL", "NULL", "NULL"), run(G.class, DATA, "SELECT NULL AND TRUE AS v FROM t"));
        assertEquals("E113", errorCode(G.class, "SELECT NULL AS v FROM t"));
    }

    @Test
    void windowsRefuseTimesTooCloseToTheEndOfTheTimeline() {
        List<G> data = List.of(new G(Long.MAX_VALUE, 1, null, 1, 0, "a"));
        assertThrows(IllegalArgumentException.class,
                () -> run(G.class, data, "SELECT COUNT(*) AS n FROM t GROUP BY TUMBLE(10s)"));
    }
}
