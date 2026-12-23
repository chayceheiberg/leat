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

import dev.leat.batch.Batch;
import dev.leat.batch.SchemaException;
import dev.leat.ingest.Ingest;
import dev.leat.ingest.RowWriter;
import dev.leat.operator.Receiver;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Owns the registered streams and the queries that read them, so data is pushed once per stream
 * and reaches every query that reads it.
 *
 * <pre>{@code
 * Engine engine = new Engine().register(StreamDef.of("trades", schema, TickUnit.MILLISECONDS)
 *         .withDefaultTimeColumn("ts"));
 * CompiledQuery perSymbol = engine.query("SELECT symbol, COUNT(*) AS n FROM trades GROUP BY symbol, TUMBLE(10s)");
 * perSymbol.output(receiver);
 * engine.push("trades", batch);
 * engine.close();
 * }</pre>
 *
 * <p>Each query has its own ingest stage, because queries may use different event-time columns, so
 * a pushed batch is copied for every reader but one. A query only sees data pushed after it was
 * added. A stream joined with itself is read twice and gets two copies.
 *
 * <p>If a stream's late policy is {@code SIDE_OUTPUT}, each query reading it needs its own
 * {@link CompiledQuery#lateOutput(Receiver) lateOutput}, because lateness depends on the query's
 * event-time column. Call it before pushing data. {@link #rows(String)} gives a writer for pushing
 * single rows.
 *
 * <p>The engine's methods are synchronized, so registering, adding queries and pushing may come
 * from different threads, but data for a stream should be pushed by one thread at a time to keep
 * its order. Stop a query with {@link #stop(CompiledQuery)}; closing it directly would make the
 * next push to its streams fail.
 */
public final class Engine implements AutoCloseable {

    private final Catalog catalog = new Catalog();
    private final Map<String, StreamDef> streams = new HashMap<>();
    private final Map<String, List<Ingest>> readers = new HashMap<>();
    private final Map<CompiledQuery, Boolean> queries = new IdentityHashMap<>();
    private boolean closed;

    /**
     * Registers a stream.
     *
     * @throws IllegalArgumentException if a stream of that name is already registered
     * @throws IllegalStateException if the engine is closed
     */
    public synchronized Engine register(StreamDef stream) {
        checkOpen();
        catalog.register(stream);
        streams.put(stream.name(), stream);
        readers.put(stream.name(), new ArrayList<>());
        return this;
    }

    /**
     * Compiles {@code sql} and starts feeding it from the streams it reads. Connect its output with
     * {@link CompiledQuery#output} before pushing data.
     *
     * @throws dev.leat.sql.SqlSyntaxException if the text is not valid SQL for the language
     * @throws QueryException if the query does not fit the registered streams or breaks a static rule
     * @throws IllegalStateException if the engine is closed
     */
    public synchronized CompiledQuery query(String sql) {
        checkOpen();
        CompiledQuery query = QueryCompiler.compile(sql, catalog);
        List<String> names = query.inputStreams();
        List<String> aliases = query.inputAliases();
        for (int i = 0; i < names.size(); i++) {
            readers.get(names.get(i)).add(query.input(aliases.get(i)));
        }
        queries.put(query, Boolean.TRUE);
        return query;
    }

    /**
     * Ends {@code query}, emitting what it still holds, and stops feeding it. Does nothing if it was
     * already stopped or did not come from this engine.
     */
    public synchronized void stop(CompiledQuery query) {
        if (queries.remove(query) == null) {
            return;
        }
        List<String> names = query.inputStreams();
        List<String> aliases = query.inputAliases();
        for (int i = 0; i < names.size(); i++) {
            readers.get(names.get(i)).remove(query.input(aliases.get(i)));
        }
        query.close();
    }

    /**
     * Sends a batch of {@code stream} to every query that reads it. The engine takes the batch: do
     * not use it afterwards. With no readers it is just released.
     *
     * @throws IllegalArgumentException if the stream is not registered
     * @throws SchemaException if the batch's schema is not the stream's
     * @throws IllegalStateException if the engine is closed
     */
    public synchronized void push(String stream, Batch batch) {
        checkOpen();
        StreamDef def = streams.get(stream);
        if (def == null) {
            throw new IllegalArgumentException("no stream called '" + stream + "'");
        }
        if (!def.schema().equals(batch.schema())) {
            throw new SchemaException("batch schema " + batch.schema() + " differs from stream '" + stream
                    + "' schema " + def.schema());
        }
        List<Ingest> to = readers.get(stream);
        if (to.isEmpty()) {
            batch.release();
            return;
        }
        for (int i = 0; i < to.size() - 1; i++) {
            to.get(i).onBatch(batch.copy());
        }
        to.get(to.size() - 1).onBatch(batch);
    }

    /**
     * Returns a writer that pushes single rows into {@code stream}, as if by {@link #push}. The
     * writer collects rows into batches of the stream's batch size, so call its {@code flush()} when
     * you want them delivered. Source watermarks written with it reach every reading query.
     *
     * @throws IllegalArgumentException if the stream is not registered
     */
    public synchronized RowWriter rows(String stream) {
        StreamDef def = streams.get(stream);
        if (def == null) {
            throw new IllegalArgumentException("no stream called '" + stream + "'");
        }
        return new RowWriter(batch -> push(stream, batch), def.schema(), def.ingest().batchSize());
    }

    /** Ends every query, emitting what each still holds. Closing twice does nothing. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (CompiledQuery query : new ArrayList<>(queries.keySet())) {
            query.close();
        }
        queries.clear();
        readers.values().forEach(List::clear);
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }
}
