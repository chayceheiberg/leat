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

import dev.leat.query.SqlSyntaxException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/**
 * A recursive-descent parser for the grammar in section 4 of the language document.
 *
 * <p>Besides plain syntax errors ({@code E001}) it reports the few static errors that need no
 * schema: {@code E103} (aggregate without a window), {@code E104} (join without {@code WITHIN})
 * and {@code E107} (zero window parameter, or a slide longer than the size).
 */
final class Parser {

    private static final String E001 = "E001";
    private static final int MAX_NESTING = 100;
    private static final int MAX_CHAIN = 1000;
    private static final Set<String> AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

    private final List<Token> tokens;
    private int index;
    private int nesting;
    /** First aggregate call seen since this field was last cleared. */
    private Token firstAggregate;

    private Parser(List<Token> tokens) {
        this.tokens = tokens;
    }

    static Query parse(String source) {
        return new Parser(Lexer.tokenize(source)).query();
    }

    // ---- token helpers ----

    private Token cur() {
        Token t = tokens.get(index);
        if (t.type() == Token.Type.ERROR) {
            throw new SqlSyntaxException(E001, t.text(), t.line(), t.column());
        }
        return t;
    }

    private Token advance() {
        Token t = cur();
        if (t.type() != Token.Type.EOF) {
            index++;
        }
        return t;
    }

    private boolean atKeyword(String word) {
        return cur().isKeyword(word);
    }

    private boolean atSymbol(String symbol) {
        return cur().isSymbol(symbol);
    }

    /** Consumes a comma if there is one. */
    private boolean comma() {
        if (atSymbol(",")) {
            advance();
            return true;
        }
        return false;
    }

    private SqlSyntaxException fail(Token at, String detail) {
        return new SqlSyntaxException(E001, detail, at.line(), at.column());
    }

    private SqlSyntaxException expected(String what) {
        Token t = cur();
        return fail(t, "expected " + what + " but found " + t.describe());
    }

    private void expectKeyword(String word) {
        if (!atKeyword(word)) {
            throw expected("keyword " + word);
        }
        advance();
    }

    private void expectSymbol(String symbol) {
        if (!atSymbol(symbol)) {
            throw expected("'" + symbol + "'");
        }
        advance();
    }

    private boolean atIdent() {
        return isIdent(cur());
    }

    private static boolean isIdent(Token t) {
        return t.type() == Token.Type.IDENT || t.type() == Token.Type.QUOTED_IDENT;
    }

    private String ident(String what) {
        if (!atIdent()) {
            throw expected(what);
        }
        return advance().text();
    }

    private void enter() {
        if (++nesting > MAX_NESTING) {
            throw fail(cur(), "expression is nested too deeply");
        }
    }

    private void leave() {
        nesting--;
    }

    private void chain(int length) {
        if (length > MAX_CHAIN) {
            throw fail(cur(), "expression has too many operators in a row");
        }
    }

    // ---- query ----

    private Query query() {
        expectKeyword("SELECT");
        Projection projection = projection();
        Token selectAggregate = firstAggregate;
        firstAggregate = null;

        expectKeyword("FROM");
        TableRef from = tableRef();
        Optional<Join> join = Optional.empty();
        if (atKeyword("JOIN")) {
            advance();
            TableRef right = tableRef();
            expectKeyword("ON");
            Expr on = expr();
            if (!atKeyword("WITHIN")) {
                Token t = cur();
                throw new SqlSyntaxException("E104",
                        "a join needs a WITHIN bound, found " + t.describe() + " instead",
                        t.line(), t.column());
            }
            advance();
            join = Optional.of(new Join(right, on, duration("a duration after WITHIN")));
        }

        Optional<Expr> where = Optional.empty();
        if (atKeyword("WHERE")) {
            advance();
            firstAggregate = null;
            where = Optional.of(expr());
            if (firstAggregate != null) {
                throw new SqlSyntaxException("E103", "an aggregate is not allowed in WHERE",
                        firstAggregate.line(), firstAggregate.column());
            }
        }

        List<Expr> keys = new ArrayList<>();
        Optional<Window> window = Optional.empty();
        if (atKeyword("GROUP")) {
            Token groupToken = advance();
            expectKeyword("BY");
            do {
                if (atKeyword("TUMBLE") || atKeyword("HOP") || atKeyword("SESSION")) {
                    Token wt = cur();
                    if (window.isPresent()) {
                        throw fail(wt, "a GROUP BY clause can have at most one window");
                    }
                    window = Optional.of(window());
                } else {
                    keys.add(expr());
                }
            } while (comma());
            if (window.isEmpty()) {
                throw new SqlSyntaxException("E103",
                        "GROUP BY needs a window (TUMBLE, HOP or SESSION); an aggregate over an "
                                + "unbounded stream is not allowed",
                        groupToken.line(), groupToken.column());
            }
        }
        Optional<Expr> having = Optional.empty();
        if (atKeyword("HAVING")) {
            Token t = advance();
            if (window.isEmpty()) {
                throw new SqlSyntaxException("E103",
                        "HAVING filters groups, so it needs a GROUP BY with a window; use WHERE to filter rows",
                        t.line(), t.column());
            }
            having = Optional.of(expr());
        }
        if (selectAggregate != null && window.isEmpty()) {
            throw new SqlSyntaxException("E103",
                    "an aggregate over an unbounded stream needs a window",
                    selectAggregate.line(), selectAggregate.column());
        }

        if (atSymbol(";")) {
            advance();
        }
        if (cur().type() != Token.Type.EOF) {
            throw expected("end of query");
        }
        return new Query(projection, from, join, where, keys, window, having);
    }

    private Projection projection() {
        if (atSymbol("*")) {
            advance();
            return new Projection.Star();
        }
        List<Projection.Item> items = new ArrayList<>();
        do {
            if (atRecordStar()) {
                items.add(recordStar());
                continue;
            }
            Expr e = expr();
            Optional<String> alias = Optional.empty();
            if (atKeyword("AS")) {
                advance();
                alias = Optional.of(ident("a column alias after AS"));
            } else if (atIdent()) {
                alias = Optional.of(advance().text());
            }
            items.add(new SelectItem(e, alias));
        } while (comma());
        return new Projection.Items(items);
    }

    /** Returns whether the next tokens are a dotted path ending in {@code .*}, without consuming them. */
    private boolean atRecordStar() {
        int i = index;
        while (isIdent(tokens.get(i)) && tokens.get(i + 1).isSymbol(".")) {
            i += 2;
        }
        return i > index && tokens.get(i).isSymbol("*");
    }

    private Projection.RecordStar recordStar() {
        List<String> path = new ArrayList<>();
        while (!atSymbol("*")) {
            path.add(ident("a record name"));
            expectSymbol(".");
        }
        advance();
        return new Projection.RecordStar(path);
    }

    private TableRef tableRef() {
        String stream = ident("a stream name");
        Optional<String> alias = Optional.empty();
        if (atKeyword("AS")) {
            advance();
            alias = Optional.of(ident("a table alias after AS"));
        } else if (atIdent()) {
            alias = Optional.of(advance().text());
        }
        Optional<String> tsColumn = Optional.empty();
        if (atKeyword("USE")) {
            advance();
            Token t = cur();
            if (t.type() != Token.Type.IDENT || !t.text().equalsIgnoreCase("TIMESTAMP")) {
                throw expected("TIMESTAMP after USE");
            }
            advance();
            tsColumn = Optional.of(ident("an event-time column name"));
        }
        return new TableRef(stream, alias, tsColumn);
    }

    private Window window() {
        Token kind = advance();
        expectSymbol("(");
        Window w;
        switch (kind.text()) {
            case "TUMBLE" -> {
                Token t = cur();
                DurationLiteral size = duration("a window size such as 10s");
                positive(size, t);
                w = new Window.Tumble(size);
            }
            case "HOP" -> {
                Token st = cur();
                DurationLiteral size = duration("a window size such as 10s");
                expectSymbol(",");
                Token lt = cur();
                DurationLiteral slide = duration("a slide such as 5s");
                positive(size, st);
                positive(slide, lt);
                if (slide.toMillis().compareTo(size.toMillis()) > 0) {
                    throw new SqlSyntaxException("E107",
                            "the slide " + slide + " is longer than the size " + size,
                            lt.line(), lt.column());
                }
                w = new Window.Hop(size, slide);
            }
            default -> {
                Token t = cur();
                DurationLiteral gap = duration("a session gap such as 5s");
                positive(gap, t);
                w = new Window.Session(gap);
            }
        }
        expectSymbol(")");
        return w;
    }

    private static void positive(DurationLiteral d, Token at) {
        if (d.amount() == 0) {
            throw new SqlSyntaxException("E107", "window parameters must be positive, found " + d,
                    at.line(), at.column());
        }
    }

    private DurationLiteral duration(String what) {
        Token t = cur();
        if (t.type() != Token.Type.DURATION) {
            throw expected(what);
        }
        advance();
        return durationOf(t);
    }

    private static DurationLiteral durationOf(Token t) {
        String text = t.text();
        int split = 0;
        while (Character.isDigit(text.charAt(split))) {
            split++;
        }
        return new DurationLiteral(
                Long.parseLong(text.substring(0, split)), DurationUnit.ofSuffix(text.substring(split)));
    }

    // ---- expressions ----

    private Expr expr() {
        enter();
        try {
            return or();
        } finally {
            leave();
        }
    }

    private Expr or() {
        Expr left = and();
        int n = 0;
        while (atKeyword("OR")) {
            advance();
            left = new Expr.Binary(BinaryOp.OR, left, and());
            chain(++n);
        }
        return left;
    }

    private Expr and() {
        Expr left = not();
        int n = 0;
        while (atKeyword("AND")) {
            advance();
            left = new Expr.Binary(BinaryOp.AND, left, not());
            chain(++n);
        }
        return left;
    }

    private Expr not() {
        if (atKeyword("NOT")) {
            advance();
            enter();
            try {
                return new Expr.Unary(Expr.UnaryOp.NOT, not());
            } finally {
                leave();
            }
        }
        return comparison();
    }

    private Expr comparison() {
        Expr left = additive();
        Token t = cur();
        if (t.type() == Token.Type.SYMBOL) {
            BinaryOp op = switch (t.text()) {
                case "=" -> BinaryOp.EQ;
                case "<>" -> BinaryOp.NE;
                case "<" -> BinaryOp.LT;
                case "<=" -> BinaryOp.LE;
                case ">" -> BinaryOp.GT;
                case ">=" -> BinaryOp.GE;
                default -> null;
            };
            if (op != null) {
                advance();
                return new Expr.Binary(op, left, additive());
            }
        } else if (t.isKeyword("BETWEEN")) {
            advance();
            Expr low = additive();
            expectKeyword("AND");
            return new Expr.Between(left, low, additive());
        } else if (t.isKeyword("IS")) {
            advance();
            boolean negated = atKeyword("NOT");
            if (negated) {
                advance();
            }
            expectKeyword("NULL");
            return new Expr.IsNull(left, negated);
        }
        return left;
    }

    private Expr additive() {
        Expr left = multiplicative();
        int n = 0;
        while (atSymbol("+") || atSymbol("-")) {
            BinaryOp op = advance().text().equals("+") ? BinaryOp.ADD : BinaryOp.SUB;
            left = new Expr.Binary(op, left, multiplicative());
            chain(++n);
        }
        return left;
    }

    private Expr multiplicative() {
        Expr left = unary();
        int n = 0;
        while (atSymbol("*") || atSymbol("/") || atSymbol("%")) {
            BinaryOp op = switch (advance().text()) {
                case "*" -> BinaryOp.MUL;
                case "/" -> BinaryOp.DIV;
                default -> BinaryOp.MOD;
            };
            left = new Expr.Binary(op, left, unary());
            chain(++n);
        }
        return left;
    }

    private Expr unary() {
        if (atSymbol("-")) {
            advance();
            enter();
            try {
                return new Expr.Unary(Expr.UnaryOp.NEGATE, unary());
            } finally {
                leave();
            }
        }
        return primary();
    }

    private Expr primary() {
        Token t = cur();
        switch (t.type()) {
            case INTEGER -> {
                advance();
                return new Expr.IntegerLiteral(Long.parseLong(t.text()));
            }
            case DECIMAL -> {
                advance();
                return new Expr.DecimalLiteral(new BigDecimal(t.text()));
            }
            case STRING -> {
                advance();
                return new Expr.StringLiteral(t.text());
            }
            case DURATION -> {
                advance();
                return durationOf(t);
            }
            case KEYWORD -> {
                if (t.text().equals("TRUE") || t.text().equals("FALSE")) {
                    advance();
                    return new Expr.BooleanLiteral(t.text().equals("TRUE"));
                }
                if (t.text().equals("NULL")) {
                    advance();
                    return new Expr.NullLiteral();
                }
                if (t.text().equals("CASE")) {
                    return caseExpr();
                }
            }
            case SYMBOL -> {
                if (t.text().equals("(")) {
                    advance();
                    Expr inner = expr();
                    expectSymbol(")");
                    return inner;
                }
            }
            case IDENT, QUOTED_IDENT -> {
                return identifierExpr();
            }
            default -> { }
        }
        throw expected("an expression");
    }

    private Expr caseExpr() {
        advance();
        Optional<Expr> operand = atKeyword("WHEN") ? Optional.empty() : Optional.of(expr());
        List<Expr.When> whens = new ArrayList<>();
        do {
            expectKeyword("WHEN");
            Expr test = expr();
            expectKeyword("THEN");
            whens.add(new Expr.When(test, expr()));
        } while (atKeyword("WHEN"));
        Optional<Expr> otherwise = Optional.empty();
        if (atKeyword("ELSE")) {
            advance();
            otherwise = Optional.of(expr());
        }
        expectKeyword("END");
        return new Expr.Case(operand, whens, otherwise);
    }

    private Expr identifierExpr() {
        Token nameToken = advance();
        String name = nameToken.text();
        if (atSymbol("(")) {
            advance();
            if (AGGREGATES.contains(name.toUpperCase(Locale.ROOT)) && firstAggregate == null) {
                firstAggregate = nameToken;
            }
            if (atSymbol("*")) {
                advance();
                expectSymbol(")");
                return new Expr.FunctionCall(name, true, List.of());
            }
            List<Expr> args = new ArrayList<>();
            if (!atSymbol(")")) {
                do {
                    args.add(expr());
                } while (comma());
            }
            expectSymbol(")");
            return new Expr.FunctionCall(name, false, args);
        }
        List<String> path = new ArrayList<>();
        path.add(name);
        while (atSymbol(".")) {
            advance();
            path.add(ident("a column name after '.'"));
        }
        return new Expr.ColumnRef(path);
    }
}
