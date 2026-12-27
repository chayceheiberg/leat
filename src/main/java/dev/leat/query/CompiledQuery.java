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
    private final String unsupported;

    CompiledQuery(List<Ingest> inputs, List<String> aliases, List<String> streams, Emitter last, Schema outputSchema,
            List<String> names, List<SqlType> types, String sql, List<Stateful> stateful, String unsupported) {
        this.inputs = List.copyOf(inputs);
        this.aliases = List.copyOf(aliases);
        this.streams = List.copyOf(streams);
        this.last = last;
        this.outputSchema = outputSchema;
        this.outputNames = List.copyOf(names);
        this.outputTypes = List.copyOf(types);
        this.sql = sql;
        this.stateful = List.copyOf(stateful);
        this.unsupported = unsupported;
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

    /** Returns the stages that hold state, in a fixed order: the inputs, then the operators. */
    List<Stateful> stateful() {
        return stateful;
    }

    /** Returns what in the query cannot be checkpointed yet, or null if all of it can. */
    String unsupported() {
        return unsupported;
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
