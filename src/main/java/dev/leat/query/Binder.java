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
import dev.leat.query.BoundQuery.JoinInfo;
import dev.leat.query.BoundQuery.Output;
import dev.leat.query.BoundQuery.Source;
import dev.leat.query.BoundQuery.WindowKind;
import dev.leat.internal.sql.BinaryOp;
import dev.leat.internal.sql.DurationLiteral;
import dev.leat.internal.sql.Expr;
import dev.leat.internal.sql.Join;
import dev.leat.internal.sql.Projection;
import dev.leat.internal.sql.Query;
import dev.leat.internal.sql.SelectItem;
import dev.leat.internal.sql.TableRef;
import dev.leat.internal.sql.Window;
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
 * <p>A query reads one stream, or two streams joined with {@code JOIN ... ON ... WITHIN}. Columns
 * are resolved to positions in the input's columns: for a join, the left stream's columns followed
 * by the right's. Every column reference is rewritten to its stream alias and the column's whole
 * name, so the same column written with and without a qualifier compares equal, and so do
 * {@code venue.name} and {@code "venue.name"}.
 *
 * <p>The {@code ON} condition is split into its {@code AND}ed parts. Equalities between a column of
 * each stream become the join's keys, and every other part is an extra condition applied to joined
 * rows, like {@code WHERE}.
 */
final class Binder {

    private static final String WINDOW_START = "window_start";
    private static final String WINDOW_END = "window_end";
    private static final Set<String> AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

    /** One stream of the query: its alias, where its columns start in the input, and its time column. */
    private record Side(StreamDef def, String alias, String timeColumn, int offset) {
        Schema schema() {
            return def.schema();
        }
    }

    private final List<Side> sides;

    /** Binds {@code query} against {@code catalog}. */
    static BoundQuery bind(Query query, Catalog catalog) {
        List<Side> sides = new ArrayList<>();
        sides.add(side(query.from(), catalog, 0));
        if (query.join().isPresent()) {
            Join join = query.join().get();
            Side left = sides.get(0);
            Side right = side(join.right(), catalog, left.schema().size());
            if (left.alias().equals(right.alias())) {
                throw new QueryException("E111", "alias '" + left.alias() + "' is used for two table references");
            }
            if (left.def().tickUnit() != right.def().tickUnit()) {
                throw new QueryException("E112", "streams '" + left.def().name() + "' and '" + right.def().name()
                        + "' have different tick units (" + left.def().tickUnit() + " and " + right.def().tickUnit() + ")");
            }
            sides.add(right);
        }
        return new Binder(sides).bindQuery(query);
    }

    private Binder(List<Side> sides) {
        this.sides = List.copyOf(sides);
    }

    private static Side side(TableRef ref, Catalog catalog, int offset) {
        StreamDef def = catalog.find(ref.stream())
                .orElseThrow(() -> new QueryException("E101", "unknown stream '" + ref.stream() + "'"));
        return new Side(def, ref.effectiveAlias(), timeColumn(def, ref), offset);
    }

    private BoundQuery bindQuery(Query q) {
        boolean windowed = q.window().isPresent();
        JoinInfo joinInfo = null;
        List<Node> extra = new ArrayList<>();
        if (q.join().isPresent()) {
            Join join = q.join().get();
            Side right = sides.get(1);
            joinInfo = new JoinInfo(new ArrayList<>(), new ArrayList<>(), ticks(join.within(), "WITHIN bound"),
                    sides.get(0).alias() + ".", right.alias() + ".");
            bindOn(canon(join.on()), joinInfo, extra);
        }
        List<Source> sources = new ArrayList<>();
        for (Side s : sides) {
            sources.add(new Source(s.def(), s.alias(), s.timeColumn()));
        }
        if (!windowed && (!q.groupKeys().isEmpty() || q.having().isPresent())) {
            throw new QueryException("E103", "GROUP BY needs a window (TUMBLE, HOP or SESSION)");
        }

        if (q.where().isPresent()) {
            Node w = adopt(bind(canon(q.where().get()), new InputScope()), SqlType.BOOLEAN);
            if (w.type() != SqlType.BOOLEAN) {
                throw new QueryException("E105", "WHERE must be BOOLEAN, not " + w.type());
            }
            extra.add(w);
        }
        Node where = null;
        for (Node condition : extra) {
            where = where == null ? condition : new Nodes.Logic(true, where, condition);
        }

        List<Projection.Item> items = switch (q.projection()) {
            case Projection.Items i -> i.items();
            case Projection.Star s -> List.of();
        };
        boolean star = q.projection() instanceof Projection.Star;

        if (!windowed) {
            List<SelectItem> columns = canonItems(items);
            for (SelectItem item : columns) {
                if (!aggregatesIn(item.expr()).isEmpty()) {
                    throw new QueryException("E103", "an aggregate needs a window: " + item.expr());
                }
            }
            return new BoundQuery(sources, joinInfo, where, WindowKind.NONE, 0, 0, List.of(), List.of(), null, star,
                    unwindowedOutputs(star, columns));
        }
        if (star) {
            throw new QueryException("E106", "SELECT * cannot be used with a window");
        }
        return bindWindowed(q, items, sources, joinInfo, where);
    }

    private BoundQuery bindWindowed(
            Query q, List<Projection.Item> projection, List<Source> sources, JoinInfo join, Node where) {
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
            requireTyped(node, "GROUP BY " + raw);
            if (node.type() == SqlType.OBJECT) {
                throw new QueryException("E105", "cannot group by " + raw + ": unsupported type");
            }
            keyIndex.put(key, keys.size());
            keys.add(node);
        }

        List<SelectItem> items = canonItems(projection);
        Map<Expr, Integer> aggIndex = new LinkedHashMap<>();
        List<AggCall> aggs = new ArrayList<>();
        Optional<Expr> havingExpr = q.having().map(this::canon);
        List<Expr> overGroups = new ArrayList<>();
        items.forEach(item -> overGroups.add(item.expr()));
        havingExpr.ifPresent(overGroups::add);
        for (Expr e : overGroups) {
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
            Node node = bind(items.get(i).expr(), post);
            String name = items.get(i).outputName(i + 1);
            requireTyped(node, "output column '" + name + "'");
            if (!names.add(name)) {
                throw new QueryException("E108", "duplicate output column '" + name + "'");
            }
            outputs.add(new Output(name, node, node.type()));
        }
        Node having = null;
        if (havingExpr.isPresent()) {
            having = adopt(bind(havingExpr.get(), post), SqlType.BOOLEAN);
            if (having.type() != SqlType.BOOLEAN) {
                throw new QueryException("E105", "HAVING must be BOOLEAN, not " + having.type());
            }
        }
        return new BoundQuery(sources, join, where, kind, size, slide, keys, aggs, having, false, outputs);
    }

    private List<Output> unwindowedOutputs(boolean star, List<SelectItem> items) {
        List<Output> outputs = new ArrayList<>();
        if (star) {
            for (Side side : sides) {
                Schema schema = side.schema();
                for (int c = 0; c < schema.size(); c++) {
                    String name = sides.size() == 1 ? schema.name(c) : side.alias() + "." + schema.name(c);
                    SqlType type = SqlType.ofColumn(schema, c);
                    outputs.add(new Output(name, new Nodes.Col(side.offset() + c, type, schema.isNullable(c)), type));
                }
            }
            return outputs;
        }
        InputScope input = new InputScope();
        Set<String> names = new HashSet<>();
        for (int i = 0; i < items.size(); i++) {
            Node node = bind(items.get(i).expr(), input);
            String name = items.get(i).outputName(i + 1);
            requireTyped(node, "output column '" + name + "'");
            if (!names.add(name)) {
                throw new QueryException("E108", "duplicate output column '" + name + "'");
            }
            outputs.add(new Output(name, node, node.type()));
        }
        return outputs;
    }

    // ---- event time, durations ----

    private static String timeColumn(StreamDef stream, TableRef ref) {
        Schema schema = stream.schema();
        Optional<String> chosen = ref.timestampColumn();
        String column = chosen.or(stream::defaultTimeColumn).orElseThrow(() -> new QueryException("E109",
                "stream '" + stream.name() + "' has no default event-time column and the query has no USE TIMESTAMP"));
        int index = indexOf(schema, column);
        if (index < 0) {
            throw new QueryException("E110", "event-time column '" + column + "' does not exist in '" + stream.name() + "'");
        }
        SqlType type = SqlType.ofColumn(schema, index);
        if (type != SqlType.LONG && type != SqlType.INT) {
            throw new QueryException("E110", "event-time column '" + column + "' must be LONG or INT, not " + type);
        }
        if (schema.isNullable(index)) {
            throw new QueryException("E110", "event-time column '" + column + "' must not be nullable: every row needs a time");
        }
        return column;
    }

    /** Returns the position of {@code name} in {@code schema}, or -1. */
    private static int indexOf(Schema schema, String name) {
        try {
            return schema.indexOf(name);
        } catch (SchemaException e) {
            return -1;
        }
    }

    private long ticks(DurationLiteral d, String what) {
        TickUnit unit = sides.get(0).def().tickUnit();
        OptionalLong ticks = unit.ticksIn(d);
        if (ticks.isEmpty()) {
            throw new QueryException("E107", what + " " + d + " is not a whole number of "
                    + unit.name().toLowerCase(Locale.ROOT) + " ticks");
        }
        if (ticks.getAsLong() == 0) {
            throw new QueryException("E107", what + " must be positive, not " + d);
        }
        return ticks.getAsLong();
    }

    // ---- canonical form ----

    /** Returns the select list with canonical expressions, and each {@code path.*} replaced by its columns. */
    private List<SelectItem> canonItems(List<Projection.Item> items) {
        List<SelectItem> out = new ArrayList<>();
        for (Projection.Item item : items) {
            switch (item) {
                case SelectItem s -> out.add(new SelectItem(canon(s.expr()), s.alias()));
                case Projection.RecordStar star -> expand(star, out);
            }
        }
        return out;
    }

    /** Adds an item for every column of the record that {@code star} names, in schema order. */
    private void expand(Projection.RecordStar star, List<SelectItem> out) {
        List<String> path = star.path();
        String written = String.join(".", path);
        List<Side> candidates = sides;
        String record = written;
        Optional<Side> qualifier = findSide(path.get(0));
        if (qualifier.isPresent()) {
            if (path.size() == 1) {
                throw new QueryException("E102", "'" + written + "' in '" + written
                        + ".*' is a stream, not a record; only the fields of a nested record can be listed this way");
            }
            candidates = List.of(qualifier.get());
            record = String.join(".", path.subList(1, path.size()));
        }
        Side found = null;
        for (Side side : candidates) {
            if (firstField(side.schema(), record).isPresent()) {
                if (found != null) {
                    throw ambiguous("record", record, found, side);
                }
                found = side;
            }
        }
        if (found == null) {
            throw new QueryException("E102", "'" + written + "' in '" + written + ".*' is not a record");
        }
        Schema schema = found.schema();
        for (int c = 0; c < schema.size(); c++) {
            if (schema.name(c).startsWith(record + ".")) {
                out.add(new SelectItem(resolved(found, schema.name(c)), Optional.empty()));
            }
        }
    }

    /** Returns the first column inside the nested record {@code record}, or empty if there is no such record. */
    private static Optional<String> firstField(Schema schema, String record) {
        for (int c = 0; c < schema.size(); c++) {
            if (schema.name(c).startsWith(record + ".")) {
                return Optional.of(schema.name(c));
            }
        }
        return Optional.empty();
    }

    /** Rewrites an expression so equal expressions are equal records: resolved columns, upper-case functions. */
    private Expr canon(Expr e) {
        return switch (e) {
            case Expr.ColumnRef ref -> qualify(ref);
            case Expr.FunctionCall f -> new Expr.FunctionCall(
                    f.name().toUpperCase(Locale.ROOT), f.star(), f.args().stream().map(this::canon).toList());
            case Expr.Binary b -> new Expr.Binary(b.op(), canon(b.left()), canon(b.right()));
            case Expr.Unary u -> new Expr.Unary(u.op(), canon(u.operand()));
            case Expr.Between b -> new Expr.Between(canon(b.value()), canon(b.low()), canon(b.high()));
            case Expr.IsNull n -> new Expr.IsNull(canon(n.operand()), n.negated());
            case Expr.Case c -> new Expr.Case(c.operand().map(this::canon),
                    c.whens().stream().map(w -> new Expr.When(canon(w.test()), canon(w.result()))).toList(),
                    c.otherwise().map(this::canon));
            default -> e;
        };
    }

    /**
     * Resolves a column path to the alias of the stream it belongs to and the column's whole name.
     * If the first of several segments is an alias, the rest is a column of that stream. Otherwise
     * the whole path is a column, looked up in every stream. A single name that exists in no stream
     * is left as it is (it may be {@code window_start} or {@code window_end}, or an error that the
     * scope reports). A name in both streams of a join must be written with its alias.
     */
    private Expr.ColumnRef qualify(Expr.ColumnRef ref) {
        Optional<Side> qualifier = ref.qualifier().flatMap(this::findSide);
        if (qualifier.isPresent()) {
            Side side = qualifier.get();
            if (indexOf(side.schema(), ref.name()) < 0) {
                throw notAColumn(ref.name(), List.of(side), side.alias() + ".",
                        "unknown column '" + ref.name() + "' in '" + side.alias() + "'");
            }
            return resolved(side, ref.name());
        }
        String name = String.join(".", ref.path());
        Side found = null;
        for (Side side : sides) {
            if (indexOf(side.schema(), name) >= 0) {
                if (found != null) {
                    throw ambiguous("column", name, found, side);
                }
                found = side;
            }
        }
        if (found != null) {
            return resolved(found, name);
        }
        if (ref.qualifier().isPresent()) {
            throw notAColumn(name, sides, "", "unknown column '" + name + "', and '" + ref.qualifier().get()
                    + "' is not a table or alias");
        }
        return ref;
    }

    private static Expr.ColumnRef resolved(Side side, String column) {
        return new Expr.ColumnRef(List.of(side.alias(), column));
    }

    private static QueryException ambiguous(String what, String name, Side first, Side second) {
        return new QueryException("E102", what + " '" + name + "' is ambiguous: it is in both '"
                + first.alias() + "' and '" + second.alias() + "'; write it with its alias");
    }

    /**
     * Returns the error for a name that is no column of {@code in}: {@code E114} if it is a nested
     * record there, else {@code E102} with the message {@code unknown}.
     */
    private static QueryException notAColumn(String name, List<Side> in, String prefix, String unknown) {
        for (Side side : in) {
            Optional<String> field = firstField(side.schema(), name);
            if (field.isPresent()) {
                return new QueryException("E114", "'" + prefix + name + "' is a record, not a column; use its fields, such as "
                        + prefix + field.get() + ", or list them all with " + prefix + name + ".* in the select list");
            }
        }
        return new QueryException("E102", unknown);
    }

    private Optional<Side> findSide(String alias) {
        return sides.stream().filter(side -> side.alias().equals(alias)).findFirst();
    }

    // ---- joins ----

    /**
     * Splits a canonical {@code ON} condition at its top-level {@code AND}s. An equality between a
     * column of each stream is a join key; everything else is an extra condition on joined rows.
     */
    private void bindOn(Expr on, JoinInfo join, List<Node> extra) {
        List<Expr> parts = new ArrayList<>();
        flattenAnd(on, parts);
        Side left = sides.get(0);
        Side right = sides.get(1);
        for (Expr part : parts) {
            if (part instanceof Expr.Binary b && b.op() == BinaryOp.EQ
                    && b.left() instanceof Expr.ColumnRef l && b.right() instanceof Expr.ColumnRef r
                    && l.qualifier().isPresent() && r.qualifier().isPresent()
                    && !l.qualifier().get().equals(r.qualifier().get())) {
                Expr.ColumnRef lc = l.qualifier().get().equals(left.alias()) ? l : r;
                Expr.ColumnRef rc = lc == l ? r : l;
                int li = left.schema().indexOf(lc.name());
                int ri = right.schema().indexOf(rc.name());
                if (left.schema().type(li) != right.schema().type(ri)
                        || !left.schema().javaType(li).equals(right.schema().javaType(ri))) {
                    throw new QueryException("E105", "join key " + lc.qualifier().get() + "." + lc.name() + " ("
                            + SqlType.ofColumn(left.schema(), li) + ") and " + rc.qualifier().get() + "." + rc.name()
                            + " (" + SqlType.ofColumn(right.schema(), ri) + ") must have the same type");
                }
                join.leftKeys().add(lc.name());
                join.rightKeys().add(rc.name());
                continue;
            }
            Node condition = adopt(bind(part, new InputScope()), SqlType.BOOLEAN);
            if (condition.type() != SqlType.BOOLEAN) {
                throw new QueryException("E105", "ON must be BOOLEAN, not " + condition.type());
            }
            extra.add(condition);
        }
        if (join.leftKeys().isEmpty()) {
            throw new QueryException("E105",
                    "ON needs an equality between a column of each stream, such as a.id = b.id");
        }
    }

    private static void flattenAnd(Expr e, List<Expr> out) {
        if (e instanceof Expr.Binary b && b.op() == BinaryOp.AND) {
            flattenAnd(b.left(), out);
            flattenAnd(b.right(), out);
        } else {
            out.add(e);
        }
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
            case Expr.IsNull n -> collectAggregates(n.operand(), out);
            case Expr.Case c -> {
                c.operand().ifPresent(o -> collectAggregates(o, out));
                for (Expr.When w : c.whens()) {
                    collectAggregates(w.test(), out);
                    collectAggregates(w.result(), out);
                }
                c.otherwise().ifPresent(o -> collectAggregates(o, out));
            }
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
                Node counted = adopt(bind(call.args().get(0), input), SqlType.LONG);
                // COUNT(x) counts the rows where x is not null. For a column that is never null that
                // is every row, so no argument is computed.
                return new AggCall(kind, counted.nullable() ? counted : null, SqlType.LONG);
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
            if (e instanceof Expr.ColumnRef ref && ref.qualifier().isPresent()) {
                Side side = findSide(ref.qualifier().get()).orElseThrow();
                int index = side.schema().indexOf(ref.name());
                return Optional.of(new Nodes.Col(side.offset() + index, SqlType.ofColumn(side.schema(), index),
                        side.schema().isNullable(index)));
            }
            return Optional.empty();
        }

        @Override
        public Node unknownColumn(Expr.ColumnRef ref) {
            throw notAColumn(ref.name(), sides, "", "unknown column '" + ref.name() + "'");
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
                return Optional.of(new Nodes.Col(k, keys.get(k).type(), keys.get(k).nullable()));
            }
            Integer a = aggIndex.get(e);
            if (a != null) {
                return Optional.of(new Nodes.Col(keys.size() + a, aggs.get(a).resultType(), aggs.get(a).nullable()));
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
            if (ref.qualifier().isEmpty()) {
                throw notAColumn(ref.name(), sides, "", "unknown column '" + ref.name() + "'");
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
            case Expr.NullLiteral n -> new Nodes.NullConst(SqlType.NULL);
            case Expr.IsNull n -> new Nodes.IsNull(bind(n.operand(), scope), n.negated());
            case DurationLiteral d -> Nodes.Const.ofLong(SqlType.INTERVAL, ticks(d, "duration"));
            case Expr.ColumnRef ref -> scope.unknownColumn(ref);
            case Expr.FunctionCall f -> bindFunction(f, scope);
            case Expr.Unary u -> bindUnary(u, scope);
            case Expr.Case c -> bindCase(c, scope);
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
        if (f.name().equals("COALESCE")) {
            return bindCoalesce(f, scope);
        }
        throw new QueryException("E105", "unknown function " + f.name());
    }

    private Node bindUnary(Expr.Unary u, Scope scope) {
        Node operand = bind(u.operand(), scope);
        return switch (u.op()) {
            case NEGATE -> {
                operand = adopt(operand, SqlType.LONG);
                if (!operand.type().isNumeric()) {
                    throw new QueryException("E105", "cannot negate " + operand.type());
                }
                yield new Nodes.Negate(operand);
            }
            case NOT -> {
                operand = adopt(operand, SqlType.BOOLEAN);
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
        if (op == BinaryOp.AND || op == BinaryOp.OR) {
            l = adopt(l, SqlType.BOOLEAN);
            r = adopt(r, SqlType.BOOLEAN);
        } else if (l.type() == SqlType.NULL || r.type() == SqlType.NULL) {
            SqlType t = l.type() == SqlType.NULL ? r.type() : l.type();
            t = t == SqlType.NULL ? SqlType.LONG : t;
            l = adopt(l, t);
            r = adopt(r, t);
        }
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
        if (l.type() == SqlType.NULL || r.type() == SqlType.NULL) {
            SqlType t = l.type() == SqlType.NULL ? r.type() : l.type();
            t = t == SqlType.NULL ? SqlType.LONG : t;
            l = adopt(l, t);
            r = adopt(r, t);
        }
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

    /** Gives a bare {@code NULL} the type {@code type}; any other node is returned as it is. */
    private static Node adopt(Node n, SqlType type) {
        return n.type() == SqlType.NULL ? new Nodes.NullConst(type) : n;
    }

    /** Rejects a bare {@code NULL}, which has no type to store or group by. */
    private static void requireTyped(Node n, String where) {
        if (n.type() == SqlType.NULL) {
            throw new QueryException("E113", "NULL has no type in " + where
                    + "; use it next to a typed value, as in COALESCE(a, NULL) or a = NULL");
        }
    }

    /** {@code COALESCE(a, b, ...)}: all arguments must have one type, numbers widening to each other. */
    private Node bindCoalesce(Expr.FunctionCall f, Scope scope) {
        if (f.star() || f.args().size() < 2) {
            throw new QueryException("E105", "COALESCE takes at least two arguments");
        }
        List<Node> args = new ArrayList<>();
        for (Expr a : f.args()) {
            args.add(bind(a, scope));
        }
        SqlType type = commonType(args, "COALESCE", "argument");
        return new Nodes.Coalesce(args.stream().map(a -> adopt(a, type)).toList(), type);
    }

    /**
     * {@code CASE}. With an operand, each branch's condition is {@code operand = value}. Without an
     * {@code ELSE} the result is null when no branch applies. All results must have one type, numbers
     * widening to each other.
     */
    private Node bindCase(Expr.Case c, Scope scope) {
        Optional<Node> operand = c.operand().map(o -> bind(o, scope));
        List<Node> conditions = new ArrayList<>();
        List<Node> results = new ArrayList<>();
        for (Expr.When w : c.whens()) {
            Node test = bind(w.test(), scope);
            Node condition = operand.isPresent()
                    ? compare(BinaryOp.EQ, operand.get(), test) : adopt(test, SqlType.BOOLEAN);
            if (condition.type() != SqlType.BOOLEAN) {
                throw new QueryException("E105", "WHEN must be BOOLEAN, not " + condition.type());
            }
            conditions.add(condition);
            results.add(bind(w.result(), scope));
        }
        results.add(c.otherwise().map(o -> bind(o, scope)).orElseGet(() -> new Nodes.NullConst(SqlType.NULL)));
        SqlType type = commonType(results, "CASE", "result");
        List<Node> typed = results.stream().map(r -> adopt(r, type)).toList();
        int last = typed.size() - 1;
        return new Nodes.Case(conditions, typed.subList(0, last), typed.get(last), type);
    }

    /** Returns the one type of {@code nodes}, numbers widening to each other and bare nulls ignored. */
    private static SqlType commonType(List<Node> nodes, String where, String part) {
        SqlType type = null;
        for (Node a : nodes) {
            SqlType t = a.type();
            if (t == SqlType.NULL) {
                continue;
            }
            if (type == null) {
                type = t;
            } else if (type.isNumeric() && t.isNumeric()) {
                type = SqlType.widen(type, t);
            } else if (type != t) {
                throw new QueryException("E105", where + " " + part + "s must have one type, not " + type + " and " + t);
            }
        }
        if (type == null) {
            throw new QueryException("E113", "NULL has no type in " + where + "; give it a typed " + part);
        }
        if (type == SqlType.OBJECT) {
            throw new QueryException("E105", where + " does not support " + type);
        }
        return type;
    }
}
