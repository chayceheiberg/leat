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
package dev.leat.internal.sql;

import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqlRoundTripTest {

    /** Every query that appears in section 2 of the language document, plus extra shapes. */
    static final List<String> QUERIES = List.of(
            "SELECT symbol, price * qty AS value FROM trades WHERE qty >= 100",
            "SELECT symbol, COUNT(*) AS n, window_start, window_end FROM trades GROUP BY symbol, TUMBLE(10s)",
            "SELECT COUNT(*) AS n, window_start FROM trades GROUP BY HOP(10s, 5s)",
            "SELECT symbol, COUNT(*) AS n, window_start, window_end FROM trades GROUP BY symbol, SESSION(5s)",
            "SELECT t.symbol, t.price, q.bid FROM trades AS t JOIN quotes AS q ON t.symbol = q.symbol WITHIN 2s",
            "SELECT * FROM trades",
            "SELECT s, SUM(q) AS n FROM t WHERE q > 0 GROUP BY s, TUMBLE(1s) HAVING SUM(q) > 10 AND s <> 'x' OR s IS NULL",
            "SELECT CASE WHEN a > 1 OR b THEN 'x' WHEN c THEN 'y' ELSE 'z' END AS k, CASE a + 1 WHEN 1 THEN b END * 2 FROM t",
            "SELECT CASE CASE a WHEN 1 THEN 2 END WHEN 2 THEN CASE WHEN b THEN 1 END ELSE -a END FROM t",
            "SELECT \"case\", \"end\" FROM t",
            "SELECT venue.name, t.venue.address.city, \"venue.name\", t.\"a.b\".c, a.b * c.d FROM trades AS t",
            "SELECT venue.*, price, t.venue.\"my address\".* FROM trades AS t WHERE venue.country = 'US'",
            "SELECT * FROM trades USE TIMESTAMP tradeTime",
            "SELECT a b, c AS d FROM trades t USE TIMESTAMP x WHERE a BETWEEN 1 AND 2 AND NOT b OR c;",
            "SELECT * FROM a USE TIMESTAMP t1 JOIN b y USE TIMESTAMP t2 ON a.k = y.k AND a.z > y.z WITHIN 500ms",
            "SELECT -a * -b, - -c, -(a + b), NOT NOT x, a - (b - c), a - b - c, a / (b / c), a % b * c FROM t",
            "SELECT (a OR b) AND c, a OR (b AND c), NOT (a AND b), (NOT a) = b, a = (b = c) FROM t",
            "SELECT (a BETWEEN 1 AND 2) = TRUE, (a = 1) BETWEEN 1 AND 2, a BETWEEN (b BETWEEN 1 AND 2) AND 3 FROM t",
            "SELECT 1, 3000000000, 2.50, 0.0, 'it''s', '', TRUE, false, 500ms, 10s, 5m, 2h, 1d FROM t",
            "SELECT \"my column\", \"say \"\"hi\"\"\", \"select\", \"x\".\"y z\", \"\u00e9\" FROM \"my stream\" \"my alias\"",
            "SELECT ts + 5m, ts - ts2, ABS(a - b), f(), g(1, 'x', h(*)), COUNT(DISTINCTISH) FROM t GROUP BY TUMBLE(1s)",
            "SELECT SUM(price * qty) / COUNT(*) AS v FROM t GROUP BY TUMBLE(1d)",
            "SELECT COUNT(*) FROM t WHERE a = 1 GROUP BY k1, k2 + 1, TUMBLE(1m), k3",
            "SELECT COUNT(*) FROM t GROUP BY HOP(1d, 1ms)",
            "SELECT COUNT(*) FROM t GROUP BY SESSION(2h)",
            "SELECT timestamp FROM t USE TIMESTAMP timestamp",
            "SELECT a IS NULL, a IS NOT NULL, NULL, a + 1 IS NULL, (a IS NULL) = TRUE, NOT a IS NULL FROM t",
            "SELECT COALESCE(a, NULL, 0) AS v FROM t WHERE a IS NOT NULL AND (b IS NULL OR c > 1)");

    private static void assertRoundTrips(String sql) {
        Query first = Sql.parse(sql);
        String printed = Sql.format(first);
        Query second = Sql.parse(printed);
        assertEquals(first, second, () -> sql + "\n -> " + printed);
        assertEquals(printed, Sql.format(second), "printing is stable");
        assertEquals(printed, first.toString());
        assertEquals(first.hashCode(), second.hashCode());
    }

    @Test
    void everyExampleRoundTrips() {
        for (String sql : QUERIES) {
            assertRoundTrips(sql);
        }
    }

    @Test
    void printedFormUsesMinimalParentheses() {
        assertEquals("a + b * c", Sql.format(SqlParserTest.expr("a + (b * c)")));
        assertEquals("(a + b) * c", Sql.format(SqlParserTest.expr("(a + b) * c")));
        assertEquals("a - (b - c)", Sql.format(SqlParserTest.expr("a - (b - c)")));
        assertEquals("-(-a)", Sql.format(SqlParserTest.expr("- -a")));
        assertEquals("NOT a = 1 AND b", Sql.format(SqlParserTest.expr("(NOT (a = 1)) AND b")));
    }

    @Test
    void randomExpressionsRoundTripToTheSameTree() {
        Random rnd = new Random(12345);
        for (int i = 0; i < 3000; i++) {
            Expr e = randomExpr(rnd, 5);
            String text = Sql.format(e);
            Expr reparsed = SqlParserTest.expr(text);
            assertEquals(e, reparsed, text);
        }
    }

    private static Expr randomExpr(Random rnd, int depth) {
        int pick = depth == 0 ? rnd.nextInt(5) : rnd.nextInt(17);
        return switch (pick) {
            case 0 -> new Expr.IntegerLiteral(rnd.nextInt(1000));
            case 1 -> SqlParserTest.col("c" + rnd.nextInt(3));
            case 2 -> rnd.nextBoolean() ? SqlParserTest.col("t", "x") : SqlParserTest.col("t", "r.s", "x");
            case 3 -> new Expr.StringLiteral(rnd.nextBoolean() ? "it's" : "s");
            case 4 -> new DurationLiteral(rnd.nextInt(50), DurationUnit.values()[rnd.nextInt(5)]);
            case 5, 6, 7 -> new Expr.Binary(
                    BinaryOp.values()[rnd.nextInt(BinaryOp.values().length)],
                    randomExpr(rnd, depth - 1),
                    randomExpr(rnd, depth - 1));
            case 8 -> new Expr.Unary(Expr.UnaryOp.NOT, randomExpr(rnd, depth - 1));
            case 9 -> new Expr.Unary(Expr.UnaryOp.NEGATE, randomExpr(rnd, depth - 1));
            case 10 -> new Expr.Between(
                    randomExpr(rnd, depth - 1), randomExpr(rnd, depth - 1), randomExpr(rnd, depth - 1));
            case 11 -> new Expr.FunctionCall("ABS", false, List.of(randomExpr(rnd, depth - 1)));
            case 12 -> new Expr.IsNull(randomExpr(rnd, depth - 1), rnd.nextBoolean());
            case 13 -> new Expr.NullLiteral();
            case 14, 15 -> new Expr.Case(
                    rnd.nextBoolean() ? Optional.empty() : Optional.of(randomExpr(rnd, depth - 1)),
                    rnd.nextInt(3) > 0
                            ? List.of(new Expr.When(randomExpr(rnd, depth - 1), randomExpr(rnd, depth - 1)))
                            : List.of(new Expr.When(randomExpr(rnd, depth - 1), randomExpr(rnd, depth - 1)),
                                    new Expr.When(randomExpr(rnd, depth - 1), randomExpr(rnd, depth - 1))),
                    rnd.nextBoolean() ? Optional.empty() : Optional.of(randomExpr(rnd, depth - 1)));
            default -> new Expr.BooleanLiteral(rnd.nextBoolean());
        };
    }
}
