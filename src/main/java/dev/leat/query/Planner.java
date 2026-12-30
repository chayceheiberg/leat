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
import dev.leat.ingest.Ingest;
import dev.leat.internal.checkpoint.Stateful;
import dev.leat.internal.operator.AggregateBuilder;
import dev.leat.operator.Emitter;
import dev.leat.internal.operator.HoppingAggregate;
import dev.leat.internal.operator.RowErrors;
import dev.leat.operator.Operator;
import dev.leat.internal.operator.Select;
import dev.leat.internal.operator.SessionAggregate;
import dev.leat.internal.operator.TemporalJoin;
import dev.leat.internal.operator.TumblingAggregate;
import dev.leat.internal.operator.Where;
import dev.leat.query.BoundQuery.AggCall;
import dev.leat.query.BoundQuery.Output;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Turns a {@link BoundQuery} into a pipeline of operators:
 *
 * <pre>
 * Ingest -> [Where] -> [Select: keys and aggregate arguments] -> [window aggregate]
 *        -> [Where: HAVING] -> [Select: result]
 * </pre>
 *
 * <p>For a join, two {@code Ingest}s feed a {@code TemporalJoin}, and its output takes the place of
 * the single {@code Ingest}. Its columns are the left stream's followed by the right's, named
 * {@code alias.column}. Everything after it is the same as for one stream.
 *
 * <p>The stages in brackets appear only when the query needs them. The first {@code Select} exists
 * because the window operators group by and aggregate over columns, while a query may group by or
 * aggregate any expression: it computes those expressions into columns named {@code $k0, $k1, ...}
 * (keys) and {@code $a0, ...} (aggregate arguments). The last {@code Select} computes the result
 * columns from the window operator's output, which has the keys, then the aggregates
 * ({@code $g0, ...}), then {@code window_start} and {@code window_end}.
 */
final class Planner {

    private Planner() {}

    static CompiledQuery plan(BoundQuery q, String sql) {
        List<Ingest> inputs = new ArrayList<>();
        List<Stateful> stateful = new ArrayList<>();
        List<String> aliases = new ArrayList<>();
        List<String> streams = new ArrayList<>();
        for (BoundQuery.Source source : q.sources()) {
            StreamDef def = source.stream();
            inputs.add(new Ingest(def.schema(), source.timeColumn(), def.ingest()));
            aliases.add(source.alias());
            streams.add(def.name());
            stateful.add(new IngestState(inputs.get(inputs.size() - 1)));
        }
        Emitter tail;
        Schema tailSchema;
        if (q.join() == null) {
            tail = inputs.get(0);
            tailSchema = q.sources().get(0).stream().schema();
        } else {
            TemporalJoin join = join(q);
            stateful.add(join);
            inputs.get(0).connect(join.left());
            inputs.get(1).connect(join.right());
            tail = join;
            tailSchema = join.schema();
        }

        BadRows badRows = new BadRows();
        RowErrors errors = badRows.reportedAs(names(tailSchema));
        Schema inputSchema = tailSchema;

        if (q.where() != null) {
            Node predicate = q.where();
            tail = tail.connect(new Where(predicate::isTrue, errors));
        }

        if (q.windowed()) {
            Select.Builder pre = Select.from(tailSchema).onError(errors);
            int columns = 0;
            for (int k = 0; k < q.keys().size(); k++) {
                addExpr(pre, "$k" + k, q.keys().get(k));
                columns++;
            }
            for (int a = 0; a < q.aggregates().size(); a++) {
                Node arg = q.aggregates().get(a).argument();
                if (arg != null) {
                    addExpr(pre, "$a" + a, arg);
                    columns++;
                }
            }
            if (columns > 0) {
                Select select = pre.build();
                tail = tail.connect(select);
                tailSchema = select.outputSchema();
            }
            Operator aggregate;
            Schema aggregateSchema;
            switch (q.windowKind()) {
                case TUMBLE -> {
                    TumblingAggregate op = configure(TumblingAggregate.from(tailSchema).size(q.size()), q).build();
                    aggregate = op;
                    aggregateSchema = op.outputSchema();
                    stateful.add(op);
                }
                case HOP -> {
                    HoppingAggregate op =
                            configure(HoppingAggregate.from(tailSchema).size(q.size()).slide(q.slide()), q).build();
                    aggregate = op;
                    aggregateSchema = op.outputSchema();
                    stateful.add(op);
                }
                case SESSION -> {
                    SessionAggregate op = configure(SessionAggregate.from(tailSchema).gap(q.size()), q).build();
                    stateful.add(op);
                    aggregate = op;
                    aggregateSchema = op.outputSchema();
                }
                default -> throw new IllegalStateException("unexpected window " + q.windowKind());
            }
            tail.connect(aggregate);
            tail = aggregate;
            tailSchema = aggregateSchema;
            errors = badRows.reportedAs(groupNames(q, inputSchema));
            if (q.having() != null) {
                Node having = q.having();
                tail = tail.connect(new Where(having::isTrue, errors));
            }
        }

        Schema outputSchema = tailSchema;
        if (!q.star()) {
            Select.Builder result = Select.from(tailSchema).onError(errors);
            for (Output out : q.outputs()) {
                if (out.node() instanceof Nodes.Col col) {
                    result.column(tailSchema.name(col.index()), out.name());
                } else {
                    addExpr(result, out.name(), out.node());
                }
            }
            Select select = result.build();
            tail = tail.connect(select);
            outputSchema = select.outputSchema();
        }

        List<String> names = new ArrayList<>();
        List<SqlType> types = new ArrayList<>();
        for (Output out : q.outputs()) {
            names.add(out.name());
            types.add(out.type());
        }
        return new CompiledQuery(inputs, aliases, streams, tail, outputSchema, names, types, sql, stateful,
                badRows);
    }

    private static List<String> names(Schema schema) {
        List<String> names = new ArrayList<>();
        for (int c = 0; c < schema.size(); c++) {
            names.add(schema.name(c));
        }
        return names;
    }

    /**
     * Returns what to call a window operator's output columns when reporting a bad group, since their
     * own names are internal. A key that is a plain column has that column's name; another has its
     * name in the result, or else {@code key<N>}. An aggregate is left out (null) unless the result
     * has it as a column.
     */
    private static List<String> groupNames(BoundQuery q, Schema input) {
        int keys = q.keys().size();
        List<String> names = new ArrayList<>(Collections.nCopies(keys + q.aggregates().size(), null));
        for (Output out : q.outputs()) {
            if (out.node() instanceof Nodes.Col col && col.index() < names.size()) {
                names.set(col.index(), out.name());
            }
        }
        for (int k = 0; k < keys; k++) {
            if (q.keys().get(k) instanceof Nodes.Col col) {
                names.set(k, input.name(col.index()));
            } else if (names.get(k) == null) {
                names.set(k, "key" + (k + 1));
            }
        }
        names.add("window_start");
        names.add("window_end");
        return names;
    }

    /** Builds the temporal join of a query's two streams. Joined columns are named {@code alias.column}. */
    private static TemporalJoin join(BoundQuery q) {
        BoundQuery.JoinInfo info = q.join();
        TemporalJoin.Builder builder = TemporalJoin
                .builder(q.sources().get(0).stream().schema(), q.sources().get(1).stream().schema())
                .within(info.within())
                .leftPrefix(info.leftPrefix())
                .rightPrefix(info.rightPrefix());
        for (int k = 0; k < info.leftKeys().size(); k++) {
            builder.on(info.leftKeys().get(k), info.rightKeys().get(k));
        }
        return builder.build();
    }

    /** Adds the grouping keys and the aggregates to a window operator's builder. */
    private static <B extends AggregateBuilder<B>> B configure(B builder, BoundQuery q) {
        B b = builder;
        for (int k = 0; k < q.keys().size(); k++) {
            b = b.groupBy("$k" + k);
        }
        for (int a = 0; a < q.aggregates().size(); a++) {
            AggCall call = q.aggregates().get(a);
            String as = "$g" + a;
            b = switch (call.kind()) {
                case COUNT -> call.argument() == null ? b.count(as) : b.countNonNull(as, "$a" + a);
                case SUM -> b.sum(as, "$a" + a);
                case AVG -> b.avg(as, "$a" + a);
                case MIN -> b.min(as, "$a" + a);
                case MAX -> b.max(as, "$a" + a);
            };
        }
        return b;
    }

    /** Adds a column computed by {@code node} to {@code select}. */
    private static void addExpr(Select.Builder select, String name, Node node) {
        if (node.nullable()) {
            switch (node.type()) {
                case INT -> select.intExpr(name, (b, r) -> (int) node.evalLong(b, r), node::isNull);
                case LONG, TIMESTAMP, INTERVAL -> select.longExpr(name, node::evalLong, node::isNull);
                case DOUBLE -> select.doubleExpr(name, node::evalDouble, node::isNull);
                case BOOLEAN -> select.booleanExpr(name, node::evalBool, node::isNull);
                case STRING -> select.objectExpr(name, String.class, node::evalObj, node::isNull);
                case OBJECT -> select.objectExpr(name, Object.class, node::evalObj, node::isNull);
                case NULL -> throw new IllegalStateException("cannot compute a column of type " + node.type());
            }
            return;
        }
        switch (node.type()) {
            case INT -> select.intExpr(name, (b, r) -> (int) node.evalLong(b, r));
            case LONG, TIMESTAMP, INTERVAL -> select.longExpr(name, node::evalLong);
            case DOUBLE -> select.doubleExpr(name, node::evalDouble);
            case BOOLEAN -> select.booleanExpr(name, node::evalBool);
            case STRING -> select.objectExpr(name, String.class, node::evalObj);
            case OBJECT, NULL -> throw new IllegalStateException("cannot compute a column of type " + node.type());
        }
    }
}
