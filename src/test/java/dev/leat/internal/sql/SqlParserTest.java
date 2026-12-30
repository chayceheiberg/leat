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

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlParserTest {

    // ---- helpers ----

    static Expr.ColumnRef col(String... path) {
        return new Expr.ColumnRef(List.of(path));
    }

    static Expr.IntegerLiteral num(long v) {
        return new Expr.IntegerLiteral(v);
    }

    static Expr.Binary bin(BinaryOp op, Expr l, Expr r) {
        return new Expr.Binary(op, l, r);
    }

    static DurationLiteral dur(long amount, DurationUnit unit) {
        return new DurationLiteral(amount, unit);
    }

    static SelectItem item(Expr e) {
        return new SelectItem(e, Optional.empty());
    }

    static SelectItem item(Expr e, String alias) {
        return new SelectItem(e, Optional.of(alias));
    }

    static TableRef table(String stream) {
        return new TableRef(stream, Optional.empty(), Optional.empty());
    }

    static Expr.FunctionCall countStar() {
        return new Expr.FunctionCall("COUNT", true, List.of());
    }

    /** Parses {@code SELECT <text> FROM t GROUP BY TUMBLE(1s)} and returns the single select expression. */
    static Expr expr(String text) {
        Query q = Sql.parse("SELECT " + text + " FROM t GROUP BY TUMBLE(1s)");
        return ((Projection.Items) q.projection()).items().get(0) instanceof SelectItem s ? s.expr() : null;
    }

    // ---- HAVING and CASE ----

    @Test
    void havingFollowsGroupBy() {
        Query q = Sql.parse("SELECT s FROM t GROUP BY s, TUMBLE(1s) HAVING COUNT(*) > 2;");
        assertEquals(Optional.of(bin(BinaryOp.GT, countStar(), num(2))), q.having());
        assertEquals(Optional.empty(), Sql.parse("SELECT s FROM t GROUP BY s, TUMBLE(1s)").having());
    }

    @Test
    void caseWithAndWithoutAnOperand() {
        assertEquals(
                new Expr.Case(Optional.empty(),
                        List.of(new Expr.When(col("a"), num(1)), new Expr.When(col("b"), num(2))), Optional.of(num(3))),
                expr("CASE WHEN a THEN 1 WHEN b THEN 2 ELSE 3 END"));
        assertEquals(
                new Expr.Case(Optional.of(col("a")), List.of(new Expr.When(num(1), col("b"))), Optional.empty()),
                expr("case a when 1 then b end"));
        assertEquals(
                item(new Expr.Case(Optional.empty(), List.of(new Expr.When(col("a"), num(1))), Optional.empty()), "x"),
                ((Projection.Items) Sql.parse("SELECT CASE WHEN a THEN 1 END x FROM t").projection()).items().get(0));
    }

    // ---- column paths ----

    @Test
    void aColumnPathCanHaveAnyNumberOfSegments() {
        assertEquals(col("t", "venue", "address", "city"), expr("t.venue.address.city"));
        assertEquals(col("venue.name"), expr("\"venue.name\""), "a quoted name is one segment");
        assertEquals(bin(BinaryOp.MUL, col("a", "b"), col("c", "d")), expr("a.b * c.d"));
    }

    @Test
    void aPathEndingInAStarListsARecord() {
        assertEquals(
                new Projection.Items(List.of(
                        new Projection.RecordStar(List.of("venue")),
                        item(col("price"), "p"),
                        new Projection.RecordStar(List.of("t", "a b")))),
                Sql.parse("SELECT venue.*, price AS p, t.\"a b\".* FROM t").projection());
    }

    // ---- the examples of section 2 ----

    @Test
    void filterAndProject() {
        Query q = Sql.parse("SELECT symbol, price * qty AS value\nFROM trades\nWHERE qty >= 100");
        assertEquals(
                new Query(
                        new Projection.Items(List.of(
                                item(col("symbol")),
                                item(bin(BinaryOp.MUL, col("price"), col("qty")), "value"))),
                        table("trades"),
                        Optional.empty(),
                        Optional.of(bin(BinaryOp.GE, col("qty"), num(100))),
                        List.of(),
                        Optional.empty(),
                        Optional.empty()),
                q);
    }

    @Test
    void tumblingExample() {
        Query q = Sql.parse(
                "SELECT symbol, COUNT(*) AS n, window_start, window_end\n"
                        + "FROM trades\nGROUP BY symbol, TUMBLE(10s)");
        assertEquals(
                new Projection.Items(List.of(
                        item(col("symbol")),
                        item(countStar(), "n"),
                        item(col("window_start")),
                        item(col("window_end")))),
                q.projection());
        assertEquals(List.of(col("symbol")), q.groupKeys());
        assertEquals(Optional.of(new Window.Tumble(dur(10, DurationUnit.SECONDS))), q.window());
    }

    @Test
    void hoppingExample() {
        Query q = Sql.parse("SELECT COUNT(*) AS n, window_start\nFROM trades\nGROUP BY HOP(10s, 5s)");
        assertEquals(List.of(), q.groupKeys());
        assertEquals(
                Optional.of(new Window.Hop(dur(10, DurationUnit.SECONDS), dur(5, DurationUnit.SECONDS))),
                q.window());
    }

    @Test
    void sessionExample() {
        Query q = Sql.parse(
                "SELECT symbol, COUNT(*) AS n, window_start, window_end\n"
                        + "FROM trades\nGROUP BY symbol, SESSION(5s)");
        assertEquals(List.of(col("symbol")), q.groupKeys());
        assertEquals(Optional.of(new Window.Session(dur(5, DurationUnit.SECONDS))), q.window());
    }

    @Test
    void joinExample() {
        Query q = Sql.parse(
                "SELECT t.symbol, t.price, q.bid\nFROM trades AS t\n"
                        + "JOIN quotes AS q ON t.symbol = q.symbol WITHIN 2s");
        assertEquals(
                new Projection.Items(List.of(
                        item(col("t", "symbol")), item(col("t", "price")), item(col("q", "bid")))),
                q.projection());
        assertEquals(new TableRef("trades", Optional.of("t"), Optional.empty()), q.from());
        assertEquals(
                Optional.of(new Join(
                        new TableRef("quotes", Optional.of("q"), Optional.empty()),
                        bin(BinaryOp.EQ, col("t", "symbol"), col("q", "symbol")),
                        dur(2, DurationUnit.SECONDS))),
                q.join());
    }

    // ---- select list, from, where ----

    @Test
    void starSelectsEverything() {
        assertEquals(new Projection.Star(), Sql.parse("SELECT * FROM trades").projection());
    }

    @Test
    void aliasesWithAndWithoutAs() {
        Query q = Sql.parse("SELECT a AS x, b y, c + 1 z FROM trades tr");
        assertEquals(
                new Projection.Items(List.of(
                        item(col("a"), "x"), item(col("b"), "y"), item(bin(BinaryOp.ADD, col("c"), num(1)), "z"))),
                q.projection());
        assertEquals(Optional.of("tr"), q.from().alias());
    }

    @Test
    void tableAliasInference() {
        assertEquals("trades", Sql.parse("SELECT * FROM trades").from().effectiveAlias());
        assertEquals("t", Sql.parse("SELECT * FROM trades AS t").from().effectiveAlias());
        assertEquals("t", Sql.parse("SELECT * FROM trades t").from().effectiveAlias());
    }

    @Test
    void outputNameInference() {
        Query q = Sql.parse("SELECT price, t.qty, price * qty, price * qty AS v, ABS(price) FROM trades t");
        List<SelectItem> items = ((Projection.Items) q.projection()).items().stream()
                .map(SelectItem.class::cast).toList();
        assertEquals("price", items.get(0).outputName(1));
        assertEquals("qty", items.get(1).outputName(2));
        assertEquals("col3", items.get(2).outputName(3));
        assertEquals("v", items.get(3).outputName(4));
        assertEquals("col5", items.get(4).outputName(5));
    }

    @Test
    void useTimestamp() {
        Query q = Sql.parse("SELECT * FROM trades USE TIMESTAMP tradeTime");
        assertEquals(Optional.of("tradeTime"), q.from().timestampColumn());
        assertTrue(q.from().alias().isEmpty());

        q = Sql.parse("SELECT * FROM trades AS t use timestamp tradeTime WHERE t.qty > 1");
        assertEquals(new TableRef("trades", Optional.of("t"), Optional.of("tradeTime")), q.from());
    }

    @Test
    void useTimestampOnEachSideOfAJoin() {
        Query q = Sql.parse(
                "SELECT * FROM a USE TIMESTAMP t1 JOIN b AS y USE TIMESTAMP t2 ON a.k = y.k WITHIN 1d");
        assertEquals(Optional.of("t1"), q.from().timestampColumn());
        assertEquals(Optional.of("t2"), q.join().orElseThrow().right().timestampColumn());
    }

    @Test
    void timestampIsStillAColumnName() {
        Query q = Sql.parse("SELECT timestamp, t.timestamp FROM t WHERE timestamp > 1");
        assertEquals(
                new Projection.Items(List.of(item(col("timestamp")), item(col("t", "timestamp")))),
                q.projection());
    }

    @Test
    void trailingSemicolonIsOptional() {
        assertEquals(Sql.parse("SELECT a FROM t"), Sql.parse("SELECT a FROM t;"));
    }

    @Test
    void groupWindowMayComeBeforeKeys() {
        Query q = Sql.parse("SELECT COUNT(*) FROM t GROUP BY TUMBLE(1m), k");
        assertEquals(List.of(col("k")), q.groupKeys());
        assertEquals(Optional.of(new Window.Tumble(dur(1, DurationUnit.MINUTES))), q.window());
    }

    // ---- lexical rules ----

    @Test
    void keywordsAreCaseInsensitive() {
        assertEquals(
                Sql.parse("SELECT a FROM t WHERE a BETWEEN 1 AND 2 GROUP BY TUMBLE(1s)"),
                Sql.parse("sElEcT a fRoM t wHeRe a bEtWeEn 1 aNd 2 gRoUp By tumble(1s)"));
    }

    @Test
    void identifiersAreCaseSensitive() {
        assertFalse(Sql.parse("SELECT Price FROM t").equals(Sql.parse("SELECT price FROM t")));
    }

    @Test
    void commentsAreSkipped() {
        Query q = Sql.parse("SELECT a -- the column\n, /* b is\nnot wanted */ c FROM t -- done");
        assertEquals(new Projection.Items(List.of(item(col("a")), item(col("c")))), q.projection());
    }

    @Test
    void blockCommentsDoNotNest() {
        Query q = Sql.parse("SELECT a /* x /* y */ FROM t");
        assertEquals("t", q.from().stream());
    }

    @Test
    void quotedIdentifiers() {
        Query q = Sql.parse("SELECT \"my column\", \"say \"\"hi\"\"\", \"select\" FROM \"my stream\"");
        assertEquals(
                new Projection.Items(
                        List.of(item(col("my column")), item(col("say \"hi\"")), item(col("select")))),
                q.projection());
        assertEquals("my stream", q.from().stream());
    }

    @Test
    void literals() {
        assertEquals(num(42), expr("42"));
        assertEquals(num(3_000_000_000L), expr("3000000000"));
        assertEquals(new Expr.DecimalLiteral(new BigDecimal("2.50")), expr("2.50"));
        assertEquals(new Expr.StringLiteral("it's"), expr("'it''s'"));
        assertEquals(new Expr.StringLiteral(""), expr("''"));
        assertEquals(new Expr.BooleanLiteral(true), expr("true"));
        assertEquals(new Expr.BooleanLiteral(false), expr("FALSE"));
    }

    @ParameterizedTest
    @CsvSource({
        "500ms, 500, MILLISECONDS",
        "10s, 10, SECONDS",
        "5m, 5, MINUTES",
        "2h, 2, HOURS",
        "1d, 1, DAYS",
        "007s, 7, SECONDS"
    })
    void durationUnits(String text, long amount, DurationUnit unit) {
        assertEquals(dur(amount, unit), expr(text));
        assertEquals(
                Optional.of(new Window.Session(dur(amount, unit))),
                Sql.parse("SELECT COUNT(*) FROM t GROUP BY SESSION(" + text + ")").window());
    }

    @Test
    void durationInArithmetic() {
        assertEquals(
                bin(BinaryOp.ADD, col("ts"), dur(5, DurationUnit.MINUTES)), expr("ts + 5m"));
    }

    // ---- expressions: precedence and associativity ----

    @Test
    void multiplicationBindsTighterThanAddition() {
        assertEquals(
                bin(BinaryOp.ADD, num(1), bin(BinaryOp.MUL, num(2), num(3))), expr("1 + 2 * 3"));
        assertEquals(
                bin(BinaryOp.ADD, bin(BinaryOp.MUL, num(1), num(2)), num(3)), expr("1 * 2 + 3"));
    }

    @Test
    void additiveAndMultiplicativeAreLeftAssociative() {
        assertEquals(bin(BinaryOp.SUB, bin(BinaryOp.SUB, num(1), num(2)), num(3)), expr("1 - 2 - 3"));
        assertEquals(bin(BinaryOp.DIV, bin(BinaryOp.DIV, num(8), num(4)), num(2)), expr("8 / 4 / 2"));
        assertEquals(bin(BinaryOp.MOD, bin(BinaryOp.MUL, num(8), num(4)), num(3)), expr("8 * 4 % 3"));
    }

    @Test
    void parenthesesOverride() {
        assertEquals(
                bin(BinaryOp.MUL, bin(BinaryOp.ADD, num(1), num(2)), num(3)), expr("(1 + 2) * 3"));
        assertEquals(
                bin(BinaryOp.SUB, num(1), bin(BinaryOp.SUB, num(2), num(3))), expr("1 - (2 - 3)"));
    }

    @Test
    void unaryMinusBindsTighterThanMultiplication() {
        assertEquals(
                bin(BinaryOp.MUL, new Expr.Unary(Expr.UnaryOp.NEGATE, col("a")), col("b")), expr("-a * b"));
        assertEquals(
                bin(BinaryOp.SUB, num(1), new Expr.Unary(Expr.UnaryOp.NEGATE, num(2))), expr("1 - -2"));
        assertEquals(
                new Expr.Unary(Expr.UnaryOp.NEGATE, new Expr.Unary(Expr.UnaryOp.NEGATE, col("a"))),
                expr("- - a"));
    }

    @Test
    void comparisonBindsLooserThanArithmetic() {
        assertEquals(
                bin(BinaryOp.LT, bin(BinaryOp.ADD, col("a"), num(1)), bin(BinaryOp.MUL, col("b"), num(2))),
                expr("a + 1 < b * 2"));
    }

    @Test
    void everyComparisonOperator() {
        assertEquals(bin(BinaryOp.EQ, col("a"), num(1)), expr("a = 1"));
        assertEquals(bin(BinaryOp.NE, col("a"), num(1)), expr("a <> 1"));
        assertEquals(bin(BinaryOp.LT, col("a"), num(1)), expr("a < 1"));
        assertEquals(bin(BinaryOp.LE, col("a"), num(1)), expr("a <= 1"));
        assertEquals(bin(BinaryOp.GT, col("a"), num(1)), expr("a > 1"));
        assertEquals(bin(BinaryOp.GE, col("a"), num(1)), expr("a >= 1"));
    }

    @Test
    void notBindsLooserThanComparisonAndTighterThanAnd() {
        Expr eq = bin(BinaryOp.EQ, col("a"), num(1));
        Expr not = new Expr.Unary(Expr.UnaryOp.NOT, eq);
        assertEquals(not, expr("NOT a = 1"));
        assertEquals(bin(BinaryOp.AND, not, col("b")), expr("NOT a = 1 AND b"));
        assertEquals(
                new Expr.Unary(Expr.UnaryOp.NOT, new Expr.Unary(Expr.UnaryOp.NOT, col("a"))), expr("NOT NOT a"));
    }

    @Test
    void andBindsTighterThanOr() {
        assertEquals(
                bin(BinaryOp.OR, col("a"), bin(BinaryOp.AND, col("b"), col("c"))), expr("a OR b AND c"));
        assertEquals(
                bin(BinaryOp.OR, bin(BinaryOp.AND, col("a"), col("b")), col("c")), expr("a AND b OR c"));
    }

    @Test
    void andOrAreLeftAssociative() {
        assertEquals(
                bin(BinaryOp.AND, bin(BinaryOp.AND, col("a"), col("b")), col("c")), expr("a AND b AND c"));
        assertEquals(
                bin(BinaryOp.OR, bin(BinaryOp.OR, col("a"), col("b")), col("c")), expr("a OR b OR c"));
    }

    @Test
    void betweenTakesAdditiveBoundsAndItsAndBelongsToIt() {
        assertEquals(
                new Expr.Between(col("a"), bin(BinaryOp.ADD, num(1), num(2)), bin(BinaryOp.MUL, num(3), num(4))),
                expr("a BETWEEN 1 + 2 AND 3 * 4"));
        assertEquals(
                bin(BinaryOp.AND, new Expr.Between(col("a"), num(1), num(2)), col("b")),
                expr("a BETWEEN 1 AND 2 AND b"));
        assertEquals(
                new Expr.Unary(Expr.UnaryOp.NOT, new Expr.Between(col("a"), num(1), num(2))),
                expr("NOT a BETWEEN 1 AND 2"));
    }

    @Test
    void isNullBindsAtTheLevelOfComparisons() {
        assertEquals(new Expr.IsNull(col("a"), false), expr("a IS NULL"));
        assertEquals(new Expr.IsNull(col("a"), true), expr("a IS NOT NULL"));
        assertEquals(new Expr.IsNull(bin(BinaryOp.ADD, col("a"), num(1)), false), expr("a + 1 IS NULL"));
        assertEquals(
                new Expr.Unary(Expr.UnaryOp.NOT, new Expr.IsNull(col("a"), false)), expr("NOT a IS NULL"));
        assertEquals(
                bin(BinaryOp.AND, new Expr.IsNull(col("a"), false), new Expr.IsNull(col("b"), true)),
                expr("a IS NULL AND b IS NOT NULL"));
        assertEquals(
                new Expr.IsNull(bin(BinaryOp.EQ, col("a"), col("b")), false), expr("(a = b) IS NULL"));
        assertEquals(new Expr.IsNull(new Expr.NullLiteral(), false), expr("null is null"));
    }

    @Test
    void nullIsALiteralAndAReservedWord() {
        assertEquals(new Expr.NullLiteral(), expr("NULL"));
        assertEquals(new Expr.NullLiteral(), expr("nUlL"));
        assertEquals(bin(BinaryOp.EQ, col("a"), new Expr.NullLiteral()), expr("a = NULL"));
        assertEquals(new Expr.FunctionCall("COALESCE", false, List.of(col("a"), new Expr.NullLiteral(), num(0))),
                expr("COALESCE(a, NULL, 0)"));
    }

    // ---- function calls ----

    @Test
    void functionCalls() {
        assertEquals(countStar(), expr("COUNT(*)"));
        assertEquals(new Expr.FunctionCall("SUM", false, List.of(col("qty"))), expr("SUM(qty)"));
        assertEquals(
                new Expr.FunctionCall("ABS", false, List.of(bin(BinaryOp.SUB, col("a"), col("b")))),
                expr("ABS(a - b)"));
        assertEquals(new Expr.FunctionCall("f", false, List.of()), expr("f()"));
        assertEquals(new Expr.FunctionCall("g", false, List.of(num(1), num(2))), expr("g(1, 2)"));
    }

    @Test
    void aggregateInsideArithmetic() {
        Query q = Sql.parse("SELECT SUM(price * qty) / COUNT(*) AS avgv FROM t GROUP BY TUMBLE(1s)");
        assertTrue(q.window().isPresent());
    }

    @Test
    void windowOnlyGroupByNeedsNoKeys() {
        assertEquals(List.of(), Sql.parse("SELECT COUNT(*) FROM t GROUP BY TUMBLE(1s)").groupKeys());
    }

    @Test
    void windowWithoutAggregateIsSyntacticallyFine() {
        Query q = Sql.parse("SELECT window_start FROM t GROUP BY TUMBLE(1s)");
        assertTrue(q.window().isPresent());
    }
}
