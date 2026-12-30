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
import java.util.stream.Collectors;

/** Writes a syntax tree back as source text that parses to an equal tree. */
final class SqlFormatter {

    private static final int NOT_LEVEL = 3;
    private static final int COMPARE_LEVEL = 4;
    private static final int ADD_LEVEL = 5;
    private static final int PRIMARY_LEVEL = 8;

    private SqlFormatter() {}

    static String format(Query q) {
        StringBuilder sb = new StringBuilder("SELECT ");
        if (q.projection() instanceof Projection.Items items) {
            List<Projection.Item> list = items.items();
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                switch (list.get(i)) {
                    case SelectItem item -> {
                        expr(sb, item.expr(), 0);
                        item.alias().ifPresent(a -> sb.append(" AS ").append(ident(a)));
                    }
                    case Projection.RecordStar star -> sb.append(path(star.path())).append(".*");
                }
            }
        } else {
            sb.append('*');
        }
        sb.append(" FROM ");
        tableRef(sb, q.from());
        q.join().ifPresent(j -> {
            sb.append(" JOIN ");
            tableRef(sb, j.right());
            sb.append(" ON ");
            expr(sb, j.on(), 0);
            sb.append(" WITHIN ").append(j.within());
        });
        q.where().ifPresent(w -> {
            sb.append(" WHERE ");
            expr(sb, w, 0);
        });
        if (q.window().isPresent() || !q.groupKeys().isEmpty()) {
            sb.append(" GROUP BY ");
            boolean first = true;
            for (Expr key : q.groupKeys()) {
                if (!first) {
                    sb.append(", ");
                }
                first = false;
                expr(sb, key, 0);
            }
            if (q.window().isPresent()) {
                if (!first) {
                    sb.append(", ");
                }
                window(sb, q.window().get());
            }
        }
        q.having().ifPresent(h -> {
            sb.append(" HAVING ");
            expr(sb, h, 0);
        });
        return sb.toString();
    }

    static String format(Expr e) {
        StringBuilder sb = new StringBuilder();
        expr(sb, e, 0);
        return sb.toString();
    }

    private static void tableRef(StringBuilder sb, TableRef t) {
        sb.append(ident(t.stream()));
        t.alias().ifPresent(a -> sb.append(" AS ").append(ident(a)));
        t.timestampColumn().ifPresent(c -> sb.append(" USE TIMESTAMP ").append(ident(c)));
    }

    private static void window(StringBuilder sb, Window w) {
        switch (w) {
            case Window.Tumble t -> sb.append("TUMBLE(").append(t.size()).append(')');
            case Window.Hop h -> sb.append("HOP(").append(h.size()).append(", ").append(h.slide()).append(')');
            case Window.Session s -> sb.append("SESSION(").append(s.gap()).append(')');
        }
    }

    static String ident(String name) {
        if (Lexer.isPlainIdentifier(name)) {
            return name;
        }
        return '"' + name.replace("\"", "\"\"") + '"';
    }

    private static String path(List<String> segments) {
        return segments.stream().map(SqlFormatter::ident).collect(Collectors.joining("."));
    }

    private static int level(Expr e) {
        return switch (e) {
            case Expr.Binary b -> b.op().precedence();
            case Expr.Between b -> COMPARE_LEVEL;
            case Expr.IsNull n -> COMPARE_LEVEL;
            case Expr.Unary u -> u.op() == Expr.UnaryOp.NOT ? NOT_LEVEL : PRIMARY_LEVEL - 1;
            default -> PRIMARY_LEVEL;
        };
    }

    /** Writes {@code e}, in parentheses if it binds looser than {@code minLevel}. */
    private static void expr(StringBuilder sb, Expr e, int minLevel) {
        boolean parens = level(e) < minLevel;
        if (parens) {
            sb.append('(');
        }
        switch (e) {
            case Expr.IntegerLiteral i -> sb.append(i.value());
            case Expr.DecimalLiteral d -> sb.append(d.value().toPlainString());
            case Expr.StringLiteral s -> sb.append('\'').append(s.value().replace("'", "''")).append('\'');
            case Expr.BooleanLiteral b -> sb.append(b.value() ? "TRUE" : "FALSE");
            case Expr.NullLiteral n -> sb.append("NULL");
            case DurationLiteral d -> sb.append(d);
            case Expr.ColumnRef c -> sb.append(path(c.path()));
            case Expr.FunctionCall f -> {
                sb.append(ident(f.name())).append('(');
                if (f.star()) {
                    sb.append('*');
                }
                for (int i = 0; i < f.args().size(); i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    expr(sb, f.args().get(i), 0);
                }
                sb.append(')');
            }
            case Expr.Unary u -> {
                if (u.op() == Expr.UnaryOp.NOT) {
                    sb.append("NOT ");
                    expr(sb, u.operand(), NOT_LEVEL);
                } else {
                    sb.append('-');
                    // Parenthesize everything but a primary, so "- -x" never prints as a comment.
                    expr(sb, u.operand(), PRIMARY_LEVEL);
                }
            }
            case Expr.Between b -> {
                expr(sb, b.value(), ADD_LEVEL);
                sb.append(" BETWEEN ");
                expr(sb, b.low(), ADD_LEVEL);
                sb.append(" AND ");
                expr(sb, b.high(), ADD_LEVEL);
            }
            case Expr.Case c -> {
                sb.append("CASE");
                c.operand().ifPresent(o -> expr(sb.append(' '), o, 0));
                for (Expr.When w : c.whens()) {
                    expr(sb.append(" WHEN "), w.test(), 0);
                    expr(sb.append(" THEN "), w.result(), 0);
                }
                c.otherwise().ifPresent(o -> expr(sb.append(" ELSE "), o, 0));
                sb.append(" END");
            }
            case Expr.IsNull n -> {
                expr(sb, n.operand(), ADD_LEVEL);
                sb.append(n.negated() ? " IS NOT NULL" : " IS NULL");
            }
            case Expr.Binary b -> {
                int p = b.op().precedence();
                boolean comparison = p == COMPARE_LEVEL;
                expr(sb, b.left(), comparison ? ADD_LEVEL : p);
                sb.append(' ').append(b.op().symbol()).append(' ');
                expr(sb, b.right(), comparison ? ADD_LEVEL : p + 1);
            }
        }
        if (parens) {
            sb.append(')');
        }
    }
}
