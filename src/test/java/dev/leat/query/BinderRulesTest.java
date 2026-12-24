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
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The static rules of the language: which queries are rejected, and with which error code. */
class BinderRulesTest {

    record R(long ts, int i, long l, double d, boolean b, String s, List<String> o) {}

    private static void assertCodes(Map<String, String> sqlToCode) {
        StringBuilder wrong = new StringBuilder();
        for (Map.Entry<String, String> e : sqlToCode.entrySet()) {
            String actual = errorCode(R.class, e.getKey());
            if (!actual.equals(e.getValue())) {
                wrong.append("\n  ").append(e.getKey()).append(" -> ").append(actual)
                        .append(" (expected ").append(e.getValue()).append(')');
            }
        }
        assertEquals("", wrong.toString());
    }

    @Test
    void aggregatesAndGroupingNeedAWindow() {
        assertCodes(Map.of(
                "SELECT i FROM t GROUP BY i", "E103",
                "SELECT COUNT(*) FROM t", "E103",
                "SELECT SUM(i) + 1 FROM t", "E103",
                "SELECT i FROM t WHERE COUNT(*) > 1", "E103"));
    }

    @Test
    void aggregateArgumentsAreChecked() {
        assertCodes(Map.of(
                "SELECT COUNT(i, l) FROM t GROUP BY TUMBLE(1s)", "E105",
                "SELECT SUM(*) FROM t GROUP BY TUMBLE(1s)", "E105",
                "SELECT SUM(i, l) FROM t GROUP BY TUMBLE(1s)", "E105",
                "SELECT SUM(s) FROM t GROUP BY TUMBLE(1s)", "E105",
                "SELECT AVG(b) FROM t GROUP BY TUMBLE(1s)", "E105",
                "SELECT MIN(b) FROM t GROUP BY TUMBLE(1s)", "E105",
                "SELECT MAX(o) FROM t GROUP BY TUMBLE(1s)", "E105"));
        assertCodes(Map.of(
                "SELECT MIN(s) AS a, MAX(d) AS b, SUM(i) AS c, AVG(l) AS e, COUNT(o) AS f FROM t GROUP BY TUMBLE(1s)",
                "none"));
    }

    @Test
    void groupingKeysMustHaveAnOrderableType() {
        assertCodes(Map.of(
                "SELECT COUNT(*) FROM t GROUP BY o, TUMBLE(1s)", "E105",
                "SELECT i, COUNT(*) AS n FROM t GROUP BY i, i, TUMBLE(1s)", "none"));
    }

    @Test
    void windowParametersMustBePositiveAndTheSlideNoLargerThanTheSize() {
        assertCodes(Map.of(
                "SELECT COUNT(*) FROM t GROUP BY TUMBLE(0s)", "E107",
                "SELECT COUNT(*) FROM t GROUP BY SESSION(0s)", "E107",
                "SELECT COUNT(*) FROM t GROUP BY HOP(1s, 0s)", "E107",
                "SELECT COUNT(*) FROM t GROUP BY HOP(1s, 2s)", "E107",
                "SELECT COUNT(*) FROM t GROUP BY HOP(2s, 2s)", "none"));
    }

    @Test
    void operatorsRejectOperandsOfTheWrongType() {
        assertCodes(Map.ofEntries(
                Map.entry("SELECT -s FROM t", "E105"),
                Map.entry("SELECT ABS(s) FROM t", "E105"),
                Map.entry("SELECT ABS(i, l) FROM t", "E105"),
                Map.entry("SELECT NOT i FROM t", "E105"),
                Map.entry("SELECT b AND 1 FROM t", "E105"),
                Map.entry("SELECT 1 OR b FROM t", "E105"),
                Map.entry("SELECT d % 2 FROM t", "E105"),
                Map.entry("SELECT s + 1 FROM t", "E105"),
                Map.entry("SELECT l * b FROM t", "E105"),
                Map.entry("SELECT s / 2 FROM t", "E105"),
                Map.entry("SELECT s = 1 FROM t", "E105"),
                Map.entry("SELECT b < b FROM t", "E105"),
                Map.entry("SELECT o = o FROM t", "E105"),
                Map.entry("SELECT i FROM t WHERE i", "E105"),
                Map.entry("SELECT COALESCE(o, o) FROM t", "E105")));
    }

    @Test
    void unknownNamesAndColumnsThatAreNotGroupingKeys() {
        assertCodes(Map.of(
                "SELECT nope FROM t", "E102",
                "SELECT nope, COUNT(*) FROM t GROUP BY TUMBLE(1s)", "E102",
                "SELECT i, COUNT(*) FROM t GROUP BY TUMBLE(1s)", "E106",
                "SELECT t.i, COUNT(*) FROM t GROUP BY TUMBLE(1s)", "E106",
                "SELECT i AS a, l AS a FROM t", "E108"));
    }

    @Test
    void joinConditionsNeedAnEqualityBetweenTheStreams() {
        record U(long ts, int i, long l, double d, String s) {}
        Map<String, String> cases = Map.ofEntries(
                Map.entry("t.i = u.i", "none"),
                Map.entry("u.i = t.i", "none"),
                Map.entry("t.s = u.s AND t.d > u.d", "none"),
                Map.entry("t.i = u.i AND t.i = 5", "none"),
                Map.entry("t.i < u.i", "E105"),
                Map.entry("t.i = t.l", "E105"),
                Map.entry("t.i = u.l", "E105"),
                Map.entry("t.i = u.i AND t.i + 1", "E105"),
                Map.entry("t.i = u.i + 1", "E105"),
                Map.entry("t.i = 5", "E105"));
        for (Map.Entry<String, String> e : cases.entrySet()) {
            String sql = "SELECT t.i FROM t JOIN u ON " + e.getKey() + " WITHIN 1s";
            assertEquals(e.getValue(), errorCode(R.class, U.class, sql), e.getKey());
        }
    }

    @Test
    void timestampsAndIntervalsOnlyCombineInTheDocumentedWays() {
        String windowed = " FROM t GROUP BY TUMBLE(1s)";
        assertCodes(Map.of(
                "SELECT window_start + window_end AS v" + windowed, "E105",
                "SELECT window_start + 1 AS v" + windowed, "E105",
                "SELECT window_start = 1 AS v" + windowed, "E105",
                "SELECT window_start < 5s AS v" + windowed, "E105",
                "SELECT window_start - window_end AS v" + windowed, "none",
                "SELECT window_start + 5s AS v, window_end - 5s AS w, 5s + 5s AS x, 5s - 5s AS y" + windowed, "none"));
    }
}
