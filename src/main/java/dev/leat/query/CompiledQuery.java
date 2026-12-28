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
import dev.leat.operator.Emitter;
import dev.leat.operator.Receiver;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * A query turned into a running pipeline of operators.
 *
 * <p>Say where results go with {@link #onRow(RowHandler)}. Callers of an {@link Engine} never
 * handle batches: results arrive as {@link Row}s and the engine takes care of the batches behind
 * them. The batch-level methods ({@link #output(Receiver)}, {@link #input()}) are for building
 * pipelines out of operators and for tests.
 *
 * <p>Like the operators it is made of, a compiled query is fed by one thread at a time, apart from
 * {@link #close()}, which may be called from another thread.
 */
public final class CompiledQuery {


    private final List<Ingest> inputs;
    private final List<String> aliases;
    private final List<String> streams;
    private final Emitter last;
    private final Schema outputSchema;
    private final List<String> outputNames;
    private final List<SqlType> outputTypes;
    private final String sql;
    private final List<Stateful> stateful;
    private final BadRows badRows;
    private volatile Throwable failure;

    CompiledQuery(List<Ingest> inputs, List<String> aliases, List<String> streams, Emitter last, Schema outputSchema,
            List<String> names, List<SqlType> types, String sql, List<Stateful> stateful,
            BadRows badRows) {
        this.inputs = List.copyOf(inputs);
        this.aliases = List.copyOf(aliases);
        this.streams = List.copyOf(streams);
        this.last = last;
        this.outputSchema = outputSchema;
        this.outputNames = List.copyOf(names);
        this.outputTypes = List.copyOf(types);
        this.sql = sql;
        this.stateful = List.copyOf(stateful);
        this.badRows = badRows;
        // Until the caller says where results go, fail with a message that says what to do, instead
        // of an operator's "has no downstream receiver".
        last.connect(batch -> {
            batch.release();
            throw new IllegalStateException(
                    "this query produced a result but has no output; call onRow(...) before pushing data");
        });
    }

    /**
     * Returns where raw batches of the query's stream go. They have the stream's schema.
     *
     * @throws IllegalStateException if the query is a join and so reads two streams; use
     *     {@link #input(String)}
     */
    public Ingest input() {
        if (inputs.size() != 1) {
            throw new IllegalStateException("this query reads two streams; choose one with input(alias)");
        }
        return inputs.get(0);
    }

    /**
     * Returns where raw batches of the table reference called {@code alias} go. The alias is the one
     * written in {@code FROM} or {@code JOIN}, or the stream's name if none was written. A stream joined
     * with itself has two aliases, and each needs its own copy of the data.
     *
     * @throws IllegalArgumentException if no table reference has that alias
     */
    public Ingest input(String alias) {
        int i = aliases.indexOf(alias);
        if (i < 0) {
            throw new IllegalArgumentException("no table reference called '" + alias + "'; have " + aliases);
        }
        return inputs.get(i);
    }

    /**
     * Advanced: like {@link #onLateRow(RowHandler)} but receives batches, which it must release.
     *
     * @throws IllegalStateException if the query is a join; use {@link #lateOutput(String, Receiver)}
     */
    public CompiledQuery lateOutput(Receiver receiver) {
        input().lateOutput(receiver);
        return this;
    }

    /** Advanced: like {@link #onLateRow(String, RowHandler)} but receives batches. */
    public CompiledQuery lateOutput(String alias, Receiver receiver) {
        input(alias).lateOutput(receiver);
        return this;
    }

    /** Returns the SQL text the query was compiled from, exactly as given. */
    String sql() {
        return sql;
    }

    /**
     * Returns what stopped this query, if an {@link Engine} stopped it because it failed. A failed
     * query gets no more data and emits nothing more; see {@link Engine}.
     */
    public Optional<Throwable> failure() {
        return Optional.ofNullable(failure);
    }

    /** Records that {@code cause} stopped this query, and notes on it which query that was. */
    void failed(Throwable cause) {
        failure = cause;
        cause.addSuppressed(new FailedQuery(sql));
    }

    /** Names the failed query in the stack trace of its exception. It has no trace of its own. */
    private static final class FailedQuery extends RuntimeException {
        private static final long serialVersionUID = 1L;

        FailedQuery(String sql) {
            super("this stopped the query: " + sql, null, false, false);
        }
    }

    /** Returns the stages that hold state, in a fixed order: the inputs, then the operators. */
    List<Stateful> stateful() {
        return stateful;
    }

    /** Returns the table aliases of the query's inputs, left first. */
    public List<String> inputAliases() {
        return aliases;
    }

    /**
     * Returns the names of the registered streams the inputs read, in the same order as
     * {@link #inputAliases()}. A stream joined with itself appears twice.
     */
    public List<String> inputStreams() {
        return streams;
    }

    /**
     * Sets where result rows go, in event-time order. Call this before pushing data. Rows are only
     * valid inside the handler; see {@link Row}.
     */
    public CompiledQuery onRow(RowHandler handler) {
        last.connect(new RowDispatch(handler));
        return this;
    }

    /**
     * Sets where result rows go as records of {@code type}, in event-time order. Call this before
     * pushing data. It is {@link #onRow(RowHandler)} with each row turned into a record; use that
     * one to read rows directly, or to hear watermarks.
     *
     * <p>Components are matched to result columns by name, with {@code windowStart} also matching
     * {@code window_start}. Every component needs a column and every column a component, and the
     * types must agree: {@code long} or {@code Long} for a {@code LONG} column (also for
     * {@code window_start}, timestamps and intervals), {@code int} or {@code Integer} for
     * {@code INT}, {@code double} or {@code Double} for {@code DOUBLE}, {@code boolean} or
     * {@code Boolean} for {@code BOOLEAN}, and an object column's class (a {@code String} for text)
     * or a superclass for the rest. A column that can be null, such as {@code MIN} of a nullable
     * column, needs a boxed component. A record is a copy: it stays valid after the handler returns.
     *
     * @throws QueryException {@code E120} if the record does not fit the result columns; the
     *     message lists every difference
     */
    public <T extends Record> CompiledQuery onRow(Class<T> type, Consumer<? super T> handler) {
        return onRow(mapped(RecordMapper.of(type, outputSchema, "result columns"), handler));
    }

    /**
     * Sets where late rows of the query's only input go, as records of {@code type}. The record's
     * components are matched to the stream's columns as in {@link #onRow(Class, Consumer)}. This
     * is {@link #onLateRow(RowHandler)} with each row turned into a record.
     *
     * @throws QueryException {@code E120} if the record does not fit the stream's columns
     * @throws IllegalStateException if the query is a join; use {@link #onLateRow(String, Class, Consumer)}
     */
    public <T extends Record> CompiledQuery onLateRow(Class<T> type, Consumer<? super T> handler) {
        return onLateRow(mapped(RecordMapper.of(type, input().schema(), "stream's columns"), handler));
    }

    /** Sets where late rows of the input called {@code alias} go, as records. See {@link #onLateRow(Class, Consumer)}. */
    public <T extends Record> CompiledQuery onLateRow(String alias, Class<T> type, Consumer<? super T> handler) {
        return onLateRow(alias, mapped(RecordMapper.of(type, input(alias).schema(), "stream's columns"), handler));
    }

    private static <T extends Record> RowHandler mapped(RecordMapper<T> mapper, Consumer<? super T> handler) {
        Objects.requireNonNull(handler, "handler");
        return row -> handler.accept(mapper.map(row));
    }

    /**
     * Sets where late rows of the query's only input go, when its stream's late policy is
     * {@code SIDE_OUTPUT}. They are rows of the stream, with the stream's columns. A query on such
     * a stream fails on its first batch if this was not called.
     *
     * @throws IllegalStateException if the query is a join; use {@link #onLateRow(String, RowHandler)}
     */
    public CompiledQuery onLateRow(RowHandler handler) {
        input().lateOutput(new RowDispatch(handler));
        return this;
    }

    /** Sets where late rows of the input called {@code alias} go. See {@link #onLateRow(RowHandler)}. */
    public CompiledQuery onLateRow(String alias, RowHandler handler) {
        input(alias).lateOutput(new RowDispatch(handler));
        return this;
    }

    /**
     * Skips rows that an expression of the query fails on, such as by dividing by zero, and gives
     * each to {@code handler}. Without this call the first such row stops the query. Call it before
     * pushing data.
     *
     * <p>A skipped row counts for nothing: it is not in the result, nor in any aggregate, not even
     * {@code COUNT(*)}. It is reported once, with the columns of the query's stream, or for a join
     * those of both streams, named {@code alias.column}.
     *
     * <p>In a windowed query the select list is computed from finished groups, so a failure there,
     * such as {@code SUM(a) / SUM(b)} where the second sum is zero, skips that group's result. What is
     * reported is then the group: its keys, {@code window_start} and {@code window_end}, and any
     * aggregate that is a result column by itself.
     *
     * <p>A bad row may be reported before the results of rows ahead of it. Only errors in the data
     * are skipped. Late rows follow the stream's late policy, and an exception from {@code handler},
     * as from any other handler, stops the query.
     */
    public CompiledQuery onBadRow(Consumer<? super BadRow> handler) {
        badRows.handler(Objects.requireNonNull(handler, "handler"));
        return this;
    }

    /**
     * Advanced: sets where result batches are sent, and returns {@code receiver}. Whoever receives a
     * batch must release it. Most callers want {@link #onRow(RowHandler)}.
     */
    public <R extends Receiver> R output(R receiver) {
        return last.connect(receiver);
    }

    /** Returns the schema of the result batches. */
    public Schema outputSchema() {
        return outputSchema;
    }

    /** Returns the names of the result columns, in order. */
    public List<String> outputNames() {
        return outputNames;
    }

    /** Returns the query types of the result columns, in order. */
    public List<SqlType> outputTypes() {
        return outputTypes;
    }

    /**
     * Ends the stream: every window that is still open is emitted, then a final watermark. For a
     * join, both inputs are ended.
     */
    public void close() {
        for (Ingest ingest : inputs) {
            ingest.close();
        }
    }
}
