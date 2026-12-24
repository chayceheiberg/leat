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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

/** What expressions evaluate to, for every type and operator, with no nulls involved except where noted. */
class ExpressionTest {

    record E(long ts, int i, long l, double d, boolean b, String s, Long ln, List<String> o) {}

    private static final List<E> DATA = List.of(
            new E(1000, 7, -3, 2.5, true, "m", null, List.of("x")),
            new E(2000, -4, 10, -0.5, false, "a", 10L, List.of("y", "z")));

    private static List<String> q(String select) {
        return run(E.class, DATA, "SELECT " + select + " FROM t");
    }

    @Test
    void integerArithmeticKeepsTheWiderTypeAndTruncates() {
        assertEquals(List.of("4", "6"), q("l + i AS v"));
        assertEquals(List.of("49", "16"), q("i * i AS v"));
        assertEquals(List.of("-10", "14"), q("l - i AS v"));
        assertEquals(List.of("3", "-2"), q("i / 2 AS v"));
        assertEquals(List.of("0", "2"), q("l / 4 AS v"));
        assertEquals(List.of("1", "-1"), q("i % 3 AS v"));
        assertEquals(List.of("-3", "2"), q("l % 4 AS v"));
    }

    @Test
    void anIntExpressionWrapsAroundLikeJavaIntWhileALongDoesNot() {
        assertEquals(List.of("-2147483642", "2147483643"), q("i + 2147483647 AS v"));
        assertEquals(List.of("2147483654", "2147483667"), q("l + 2147483647 + 10 AS v"));
    }

    @Test
    void doubleArithmeticAndMixedOperandsWidenToDouble() {
        assertEquals(List.of("5.0", "-1.0"), q("d * 2 AS v"));
        assertEquals(List.of("1.25", "-0.25"), q("d / 2 AS v"));
        assertEquals(List.of("-4.5", "3.5"), q("d - i AS v"));
        assertEquals(List.of("3.5", "0.5"), q("d + 1 AS v"));
    }

    @Test
    void unaryMinusAndAbsKeepTheirOperandType() {
        assertEquals(List.of("-7", "4"), q("-i AS v"));
        assertEquals(List.of("3", "-10"), q("-l AS v"));
        assertEquals(List.of("-2.5", "0.5"), q("-d AS v"));
        assertEquals(List.of("7", "4"), q("ABS(i) AS v"));
        assertEquals(List.of("3", "10"), q("ABS(l) AS v"));
        assertEquals(List.of("2.5", "0.5"), q("ABS(d) AS v"));
        assertEquals(List.of("7", "-4"), q("-(-i) AS v"));
    }

    @Test
    void zeroDivisorsFailTheQueryForEveryNumericType() {
        for (String bad : List.of("i / (i - 7)", "l / 0", "i % (i - 7)", "l % 0", "d / 0.0", "d / (d - d)")) {
            QueryRuntimeException e = assertThrows(QueryRuntimeException.class, () -> q(bad + " AS v"), bad);
            assertEquals(true, e.getMessage().contains("by zero"), e.getMessage());
        }
    }

    @Test
    void numbersCompareInEveryMode() {
        // double mode (an operand is a double), including a mixed int and double
        assertEquals(List.of("true/false/false/false/true/true", "false/true/true/true/false/false"),
                q("d = 2.5 AS a, d <> 2.5 AS b, d < 0 AS c, d <= -0.5 AS e, d > 0 AS f, d >= 2.5 AS g"));
        assertEquals(List.of("true", "false"), q("i = 7.0 AS a"));
        // long mode
        assertEquals(List.of("true/false/true/true/false/false", "false/true/false/true/true/true"),
                q("l = -3 AS a, l <> -3 AS b, l < 0 AS c, l <= 10 AS e, l > 5 AS f, l >= 10 AS g"));
        assertEquals(List.of("true", "false"), q("i > l AS a"));
    }

    @Test
    void stringsAndBooleansCompare() {
        assertEquals(List.of("true/false/false/false/true/true", "false/true/true/true/false/false"),
                q("s = 'm' AS a, s <> 'm' AS b, s < 'b' AS c, s <= 'a' AS e, s > 'b' AS f, s >= 'm' AS g"));
        assertEquals(List.of("true/false/true", "false/true/true"), q("b = TRUE AS a, b <> TRUE AS c, b = b AS e"));
    }

    @Test
    void timestampsAndIntervalsHaveTheirOwnArithmeticAndComparisons() {
        assertEquals(List.of("5000/5000/10000/10000/5000/true/true/true/2"),
                run(E.class, DATA, "SELECT window_start + 5s AS a, window_end - 5s AS b, window_end - window_start AS w, "
                        + "5s + 5s AS c, 10s - 5s AS d, 5s < 10s AS e, window_start <= window_end AS f, "
                        + "window_end - window_start = 10s AS g, COUNT(*) AS n FROM t GROUP BY TUMBLE(10s)"));
    }

    @Test
    void booleanLogicWithoutNulls() {
        assertEquals(List.of("true/true/false/false", "false/false/true/false"),
                q("b AND TRUE AS a, b OR FALSE AS c, NOT b AS e, b AND NOT b AS f"));
        assertEquals(List.of("false", "false"), q("i > 0 AND l > 0 AS v"));
        assertEquals(List.of("true", "true"), q("i > 0 OR l > 0 AS v"));
    }

    @Test
    void betweenWorksForNumbersAndStringsAndIsInclusive() {
        assertEquals(List.of("false", "true"), q("l BETWEEN 0 AND 10 AS v"));
        assertEquals(List.of("true", "true"), q("s BETWEEN 'a' AND 'm' AS v"));
        assertEquals(List.of("false", "true"), q("d BETWEEN -1 AND 0 AS v"));
        assertEquals(List.of("true", "false"), q("l BETWEEN -3 AND -3 AS v"));
    }

    @Test
    void literalsHaveTheTypesTheSpecSays() {
        assertEquals(List.of("3000000000/2.5/it's/500/true"),
                run(E.class, DATA, "SELECT 3000000000 AS big, 2.50 AS dec, 'it''s' AS q, 500ms AS dur, TRUE AS t "
                        + "FROM t WHERE ts = 1000"));
    }

    @Test
    void coalesceOfLongsAndPassThroughOfOtherObjects() {
        assertEquals(List.of("-3", "10"), q("COALESCE(ln, l) AS v"));
        assertEquals(List.of("[x]", "[y, z]"), q("o AS v"));
        assertEquals(List.of("[x]/m", "[y, z]/a"), q("o AS v, s AS w"));
    }

    @Test
    void countOfAnObjectColumnSkipsNulls() {
        List<E> data = List.of(
                new E(1000, 1, 1, 1, true, "a", null, List.of("x")),
                new E(1500, 1, 1, 1, true, "a", null, null),
                new E(2500, 1, 1, 1, true, "a", null, List.of()));
        assertEquals(List.of("1/2", "1/1"),
                run(E.class, data, "SELECT COUNT(o) AS n, COUNT(*) AS m FROM t GROUP BY TUMBLE(2s)"));
    }
}
