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

import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.query.BoundQuery.AggCall;
import dev.leat.query.BoundQuery.AggKind;
import dev.leat.query.BoundQuery.Output;
import dev.leat.query.BoundQuery.WindowKind;
import dev.leat.sql.BinaryOp;
import dev.leat.sql.DurationLiteral;
import dev.leat.sql.Expr;
import dev.leat.sql.Projection;
import dev.leat.sql.Query;
import dev.leat.sql.SelectItem;
import dev.leat.sql.Window;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Checks a parsed query against the catalog and the static rules of the language spec (section 7),
 * and compiles its expressions. Failures are {@link QueryException}s carrying the spec's error codes.
 *
 * <p>Queries over one stream are supported: filter and project, with an optional tumbling, hopping
 * or session window and aggregates. Joins are not bound yet.
 */
final class Binder {

    private static final String WINDOW_START = "window_start";
    private static final String WINDOW_END = "window_end";
    private static final Set<String> AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

    private final StreamDef stream;
    private final Schema schema;
    private final String alias;

    private Binder(StreamDef stream, String alias) {
        this.stream = stream;
        this.schema = stream.schema();
        this.alias = alias;
    }

    /** Binds {@code query} against {@code catalog}. */
    static BoundQuery bind(Query query, Catalog catalog) {
        if (query.join().isPresent()) {
            throw new UnsupportedOperationException("joins are not planned yet");
        }
        StreamDef def = catalog.find(query.from().stream())
                .orElseThrow(() -> new QueryException("E101", "unknown stream '" + query.from().stream() + "'"));
        return new Binder(def, query.from().effectiveAlias()).bindQuery(query);
    }

    private BoundQuery bindQuery(Query q) {
        String timeColumn = timeColumn(q);
        boolean windowed = q.window().isPresent();
        if (!windowed && !q.groupKeys().isEmpty()) {
            throw new QueryException("E103", "GROUP BY needs a window (TUMBLE, HOP or SESSION)");
        }

        Node where = null;
        if (q.where().isPresent()) {
            where = bind(canon(q.where().get()), new InputScope());
            if (where.type() != SqlType.BOOLEAN) {
                throw new QueryException("E105", "WHERE must be BOOLEAN, not " + where.type());
            }
        }

        List<SelectItem> items = switch (q.projection()) {
            case Projection.Items i -> i.items();
            case Projection.Star s -> List.of();
        };
        boolean star = q.projection() instanceof Projection.Star;

        if (!windowed) {
            for (SelectItem item : items) {
                if (!aggregatesIn(canon(item.expr())).isEmpty()) {
                    throw new QueryException("E103", "an aggregate needs a window: " + item.expr());
                }
            }
            return new BoundQuery(stream, timeColumn, where, WindowKind.NONE, 0, 0, List.of(), List.of(), star,
                    unwindowedOutputs(star, items));
        }
        if (star) {
            throw new QueryException("E106", "SELECT * cannot be used with a window");
        }
        return bindWindowed(q, items, timeColumn, where);
    }

    private BoundQuery bindWindowed(Query q, List<SelectItem> items, String timeColumn, Node where) {
        WindowKind kind;
        long size = 0;
        long slide = 0;
        switch (q.window().get()) {
            case Window.Tumble t -> {
                kind = WindowKind.TUMBLE;
                size = ticks(t.size(), "window size");
            }
            case Window.Hop h -> {
                kind = WindowKind.HOP;
                size = ticks(h.size(), "window size");
                slide = ticks(h.slide(), "window slide");
                if (slide > size) {
                    throw new QueryException("E107", "window slide " + h.slide() + " is larger than the size " + h.size());
                }
            }
            case Window.Session s -> {
                kind = WindowKind.SESSION;
                size = ticks(s.gap(), "session gap");
            }
        }

        InputScope input = new InputScope();
        Map<Expr, Integer> keyIndex = new LinkedHashMap<>();
        List<Node> keys = new ArrayList<>();
        for (Expr raw : q.groupKeys()) {
            Expr key = canon(raw);
            if (keyIndex.containsKey(key)) {
                continue;
            }
            Node node = bind(key, input);
            if (node.type() == SqlType.OBJECT) {
                throw new QueryException("E105", "cannot group by " + raw + ": unsupported type");
            }
            keyIndex.put(key, keys.size());
            keys.add(node);
        }

        List<Expr> canonItems = new ArrayList<>();
        Map<Expr, Integer> aggIndex = new LinkedHashMap<>();
        List<AggCall> aggs = new ArrayList<>();
        for (SelectItem item : items) {
            Expr e = canon(item.expr());
            canonItems.add(e);
            for (Expr.FunctionCall call : aggregatesIn(e)) {
                if (!aggIndex.containsKey(call)) {
                    aggIndex.put(call, aggs.size());
                    aggs.add(bindAggregate(call, input));
                }
            }
        }

        PostScope post = new PostScope(keyIndex, keys, aggIndex, aggs);
        List<Output> outputs = new ArrayList<>();
        Set<String> names = new HashSet<>();
        for (int i = 0; i < items.size(); i++) {
            Node node = bind(canonItems.get(i), post);
            String name = items.get(i).outputName(i + 1);
            if (!names.add(name)) {
                throw new QueryException("E108", "duplicate output column '" + name + "'");
            }
            outputs.add(new Output(name, node, node.type()));
        }
        return new BoundQuery(stream, timeColumn, where, kind, size, slide, keys, aggs, false, outputs);
    }

    private List<Output> unwindowedOutputs(boolean star, List<SelectItem> items) {
        List<Output> outputs = new ArrayList<>();
        if (star) {
            for (int c = 0; c < schema.size(); c++) {
                outputs.add(new Output(schema.name(c), new Nodes.Col(c, SqlType.ofColumn(schema, c)),
                        SqlType.ofColumn(schema, c)));
            }
            return outputs;
        }
        InputScope input = new InputScope();
        Set<String> names = new HashSet<>();
        for (int i = 0; i < items.size(); i++) {
            Node node = bind(canon(items.get(i).expr()), input);
            String name = items.get(i).outputName(i + 1);
            if (!names.add(name)) {
                throw new QueryException("E108", "duplicate output column '" + name + "'");
            }
            outputs.add(new Output(name, node, node.type()));
        }
        return outputs;
    }

    // ---- event time, durations ----

    private String timeColumn(Query q) {
        Optional<String> chosen = q.from().timestampColumn();
        String column = chosen.or(stream::defaultTimeColumn).orElseThrow(() -> new QueryException("E109",
                "stream '" + stream.name() + "' has no default event-time column and the query has no USE TIMESTAMP"));
        int index;
        try {
            index = schema.indexOf(column);
        } catch (SchemaException e) {
            throw new QueryException("E110", "event-time column '" + column + "' does not exist in '" + stream.name() + "'");
        }
        SqlType type = SqlType.ofColumn(schema, index);
        if (type != SqlType.LONG && type != SqlType.INT) {
            throw new QueryException("E110", "event-time column '" + column + "' must be LONG or INT, not " + type);
        }
        return column;
    }

    private long ticks(DurationLiteral d, String what) {
        OptionalLong ticks = stream.tickUnit().ticksIn(d);
        if (ticks.isEmpty()) {
            throw new QueryException("E107", what + " " + d + " is not a whole number of "
                    + stream.tickUnit().name().toLowerCase(Locale.ROOT) + " ticks");
        }
        if (ticks.getAsLong() == 0) {
            throw new QueryException("E107", what + " must be positive, not " + d);
        }
        return ticks.getAsLong();
    }

    // ---- canonical form ----

    /** Rewrites an expression so equal expressions are equal records: no qualifiers, upper-case functions. */
    private Expr canon(Expr e) {
        return switch (e) {
            case Expr.ColumnRef ref -> {
                if (ref.qualifier().isPresent() && !ref.qualifier().get().equals(alias)) {
                    throw new QueryException("E102", "unknown table or alias '" + ref.qualifier().get() + "'");
                }
                yield new Expr.ColumnRef(Optional.empty(), ref.name());
            }
            case Expr.FunctionCall f -> new Expr.FunctionCall(
                    f.name().toUpperCase(Locale.ROOT), f.star(), f.args().stream().map(this::canon).toList());
            case Expr.Binary b -> new Expr.Binary(b.op(), canon(b.left()), canon(b.right()));
            case Expr.Unary u -> new Expr.Unary(u.op(), canon(u.operand()));
            case Expr.Between b -> new Expr.Between(canon(b.value()), canon(b.low()), canon(b.high()));
            default -> e;
        };
    }

    // ---- aggregates ----

    /** Returns the aggregate calls in {@code e}, outermost only, in order of appearance. */
    private static List<Expr.FunctionCall> aggregatesIn(Expr e) {
        List<Expr.FunctionCall> found = new ArrayList<>();
        collectAggregates(e, found);
        return found;
    }

    private static void collectAggregates(Expr e, List<Expr.FunctionCall> out) {
        switch (e) {
            case Expr.FunctionCall f when AGGREGATES.contains(f.name()) -> out.add(f);
            case Expr.FunctionCall f -> f.args().forEach(a -> collectAggregates(a, out));
            case Expr.Binary b -> {
                collectAggregates(b.left(), out);
                collectAggregates(b.right(), out);
            }
            case Expr.Unary u -> collectAggregates(u.operand(), out);
            case Expr.Between b -> {
                collectAggregates(b.value(), out);
                collectAggregates(b.low(), out);
                collectAggregates(b.high(), out);
            }
            default -> { }
        }
    }

    private AggCall bindAggregate(Expr.FunctionCall call, InputScope input) {
        AggKind kind = AggKind.valueOf(call.name());
        if (kind == AggKind.COUNT) {
            if (!call.star()) {
                if (call.args().size() != 1) {
                    throw new QueryException("E105", "COUNT takes * or one argument");
                }
                bind(call.args().get(0), input);
            }
            return new AggCall(kind, null, SqlType.LONG);
        }
        if (call.star() || call.args().size() != 1) {
            throw new QueryException("E105", call.name() + " takes exactly one argument");
        }
        Node arg = bind(call.args().get(0), input);
        SqlType t = arg.type();
        return switch (kind) {
            case SUM -> {
                requireNumeric(call, t);
                yield new AggCall(kind, arg, t == SqlType.DOUBLE ? SqlType.DOUBLE : SqlType.LONG);
            }
            case AVG -> {
                requireNumeric(call, t);
                yield new AggCall(kind, arg, SqlType.DOUBLE);
            }
            default -> {
                if (!t.isNumeric() && t != SqlType.STRING && t != SqlType.TIMESTAMP) {
                    throw new QueryException("E105", call.name() + " needs a numeric, STRING or TIMESTAMP argument, not " + t);
                }
                yield new AggCall(kind, arg, t);
            }
        };
    }

    private static void requireNumeric(Expr.FunctionCall call, SqlType t) {
        if (!t.isNumeric()) {
            throw new QueryException("E105", call.name() + " needs a numeric argument, not " + t);
        }
    }

    // ---- scopes ----

    /** Where column references and aggregates in an expression get their meaning. */
    private interface Scope {
        /** Returns a node for {@code e} if this scope gives the whole expression a meaning. */
        Optional<Node> resolve(Expr e);

        Node unknownColumn(Expr.ColumnRef ref);

        Node aggregate(Expr.FunctionCall call);
    }

    /** The stream's own columns. Aggregates are not allowed. */
    private final class InputScope implements Scope {
        @Override
        public Optional<Node> resolve(Expr e) {
            if (e instanceof Expr.ColumnRef ref) {
                int index;
                try {
                    index = schema.indexOf(ref.name());
                } catch (SchemaException ex) {
                    return Optional.empty();
                }
                return Optional.of(new Nodes.Col(index, SqlType.ofColumn(schema, index)));
            }
            return Optional.empty();
        }

        @Override
        public Node unknownColumn(Expr.ColumnRef ref) {
            throw new QueryException("E102", "unknown column '" + ref.name() + "' in stream '" + stream.name() + "'");
        }

        @Override
        public Node aggregate(Expr.FunctionCall call) {
            throw new QueryException("E103", "aggregate " + call.name() + " is not allowed here");
        }
    }

    /**
     * The columns of the aggregate's output: grouping keys, aggregates, and the window bounds. A
     * whole sub-expression equal to a grouping key or an aggregate call is that column.
     */
    private final class PostScope implements Scope {
        private final Map<Expr, Integer> keyIndex;
        private final List<Node> keys;
        private final Map<Expr, Integer> aggIndex;
        private final List<AggCall> aggs;

        PostScope(Map<Expr, Integer> keyIndex, List<Node> keys, Map<Expr, Integer> aggIndex, List<AggCall> aggs) {
            this.keyIndex = keyIndex;
            this.keys = keys;
            this.aggIndex = aggIndex;
            this.aggs = aggs;
        }

        @Override
        public Optional<Node> resolve(Expr e) {
            Integer k = keyIndex.get(e);
            if (k != null) {
                return Optional.of(new Nodes.Col(k, keys.get(k).type()));
            }
            Integer a = aggIndex.get(e);
            if (a != null) {
                return Optional.of(new Nodes.Col(keys.size() + a, aggs.get(a).resultType()));
            }
            if (e instanceof Expr.ColumnRef ref) {
                if (ref.name().equals(WINDOW_START)) {
                    return Optional.of(new Nodes.Col(keys.size() + aggs.size(), SqlType.TIMESTAMP));
                }
                if (ref.name().equals(WINDOW_END)) {
                    return Optional.of(new Nodes.Col(keys.size() + aggs.size() + 1, SqlType.TIMESTAMP));
                }
            }
            return Optional.empty();
        }

        @Override
        public Node unknownColumn(Expr.ColumnRef ref) {
            try {
                schema.indexOf(ref.name());
            } catch (SchemaException ex) {
                throw new QueryException("E102", "unknown column '" + ref.name() + "' in stream '" + stream.name() + "'");
            }
            throw new QueryException("E106",
                    "column '" + ref.name() + "' is not a grouping key, so it cannot appear outside an aggregate");
        }

        @Override
        public Node aggregate(Expr.FunctionCall call) {
            throw new IllegalStateException("aggregate was not collected: " + call);
        }
    }

    // ---- expressions ----

    private Node bind(Expr e, Scope scope) {
        Optional<Node> resolved = scope.resolve(e);
        if (resolved.isPresent()) {
            return resolved.get();
        }
        return switch (e) {
            case Expr.IntegerLiteral l -> l.value() <= Integer.MAX_VALUE
                    ? Nodes.Const.ofLong(SqlType.INT, l.value())
                    : Nodes.Const.ofLong(SqlType.LONG, l.value());
            case Expr.DecimalLiteral d -> Nodes.Const.ofDouble(d.value().doubleValue());
            case Expr.StringLiteral s -> Nodes.Const.ofString(s.value());
            case Expr.BooleanLiteral b -> Nodes.Const.ofBool(b.value());
            case DurationLiteral d -> Nodes.Const.ofLong(SqlType.INTERVAL, ticks(d, "duration"));
            case Expr.ColumnRef ref -> scope.unknownColumn(ref);
            case Expr.FunctionCall f -> bindFunction(f, scope);
            case Expr.Unary u -> bindUnary(u, scope);
            case Expr.Binary b -> bindBinary(b, scope);
            case Expr.Between b -> {
                Node value = bind(b.value(), scope);
                Node ge = compare(BinaryOp.GE, value, bind(b.low(), scope));
                Node le = compare(BinaryOp.LE, value, bind(b.high(), scope));
                yield new Nodes.Logic(true, ge, le);
            }
        };
    }

    private Node bindFunction(Expr.FunctionCall f, Scope scope) {
        if (AGGREGATES.contains(f.name())) {
            return scope.aggregate(f);
        }
        if (f.name().equals("ABS")) {
            if (f.star() || f.args().size() != 1) {
                throw new QueryException("E105", "ABS takes exactly one argument");
            }
            Node arg = bind(f.args().get(0), scope);
            if (!arg.type().isNumeric()) {
                throw new QueryException("E105", "ABS needs a numeric argument, not " + arg.type());
            }
            return new Nodes.Abs(arg);
        }
        throw new QueryException("E105", "unknown function " + f.name());
    }

    private Node bindUnary(Expr.Unary u, Scope scope) {
        Node operand = bind(u.operand(), scope);
        return switch (u.op()) {
            case NEGATE -> {
                if (!operand.type().isNumeric()) {
                    throw new QueryException("E105", "cannot negate " + operand.type());
                }
                yield new Nodes.Negate(operand);
            }
            case NOT -> {
                if (operand.type() != SqlType.BOOLEAN) {
                    throw new QueryException("E105", "NOT needs BOOLEAN, not " + operand.type());
                }
                yield new Nodes.Not(operand);
            }
        };
    }

    private Node bindBinary(Expr.Binary b, Scope scope) {
        Node l = bind(b.left(), scope);
        Node r = bind(b.right(), scope);
        BinaryOp op = b.op();
        return switch (op) {
            case AND, OR -> {
                if (l.type() != SqlType.BOOLEAN || r.type() != SqlType.BOOLEAN) {
                    throw new QueryException("E105", op.symbol() + " needs BOOLEAN operands, not " + l.type() + " and " + r.type());
                }
                yield new Nodes.Logic(op == BinaryOp.AND, l, r);
            }
            case EQ, NE, LT, LE, GT, GE -> compare(op, l, r);
            case ADD, SUB -> new Nodes.Arith(op, l, r, additiveType(op, l.type(), r.type()));
            case MUL, DIV -> {
                requireNumeric(op, l.type(), r.type());
                SqlType t = SqlType.widen(l.type(), r.type());
                yield new Nodes.Arith(op, l, r, t);
            }
            case MOD -> {
                if (!isInteger(l.type()) || !isInteger(r.type())) {
                    throw new QueryException("E105", "% needs INT or LONG operands, not " + l.type() + " and " + r.type());
                }
                yield new Nodes.Arith(op, l, r, SqlType.widen(l.type(), r.type()));
            }
        };
    }

    private static boolean isInteger(SqlType t) {
        return t == SqlType.INT || t == SqlType.LONG;
    }

    private static void requireNumeric(BinaryOp op, SqlType l, SqlType r) {
        if (!l.isNumeric() || !r.isNumeric()) {
            throw new QueryException("E105", op.symbol() + " needs numeric operands, not " + l + " and " + r);
        }
    }

    private static SqlType additiveType(BinaryOp op, SqlType l, SqlType r) {
        if (l.isNumeric() && r.isNumeric()) {
            return SqlType.widen(l, r);
        }
        if (l == SqlType.TIMESTAMP && r == SqlType.INTERVAL) {
            return SqlType.TIMESTAMP;
        }
        if (op == BinaryOp.SUB && l == SqlType.TIMESTAMP && r == SqlType.TIMESTAMP) {
            return SqlType.INTERVAL;
        }
        if (l == SqlType.INTERVAL && r == SqlType.INTERVAL) {
            return SqlType.INTERVAL;
        }
        throw new QueryException("E105", "cannot apply " + op.symbol() + " to " + l + " and " + r);
    }

    private static Node compare(BinaryOp op, Node l, Node r) {
        SqlType lt = l.type();
        SqlType rt = r.type();
        Nodes.CompareMode mode;
        if (lt.isNumeric() && rt.isNumeric()) {
            mode = lt == SqlType.DOUBLE || rt == SqlType.DOUBLE ? Nodes.CompareMode.DOUBLE : Nodes.CompareMode.LONG;
        } else if (lt == rt && lt == SqlType.STRING) {
            mode = Nodes.CompareMode.STRING;
        } else if (lt == rt && lt == SqlType.BOOLEAN && (op == BinaryOp.EQ || op == BinaryOp.NE)) {
            mode = Nodes.CompareMode.BOOLEAN;
        } else if (lt == rt && (lt == SqlType.TIMESTAMP || lt == SqlType.INTERVAL)) {
            mode = Nodes.CompareMode.LONG;
        } else {
            throw new QueryException("E105", "cannot compare " + lt + " " + op.symbol() + " " + rt);
        }
        return new Nodes.Compare(op, l, r, mode);
    }
}
