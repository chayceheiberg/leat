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
import dev.leat.ingest.RecordWriter;
import dev.leat.ingest.RowWriter;
import dev.leat.operator.Receiver;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Owns the registered streams and the queries that read them, so data is pushed once per stream
 * and reaches every query that reads it.
 *
 * <pre>{@code
 * Engine engine = new Engine().register(StreamDef.of("trades", schema, TickUnit.MILLISECONDS)
 *         .withDefaultTimeColumn("ts"));
 * CompiledQuery perSymbol = engine.query("SELECT symbol, COUNT(*) AS n FROM trades GROUP BY symbol, TUMBLE(10s)");
 * perSymbol.onRow(row -> System.out.println(row.getString("symbol") + " " + row.getLong("n")));
 * RowWriter rows = engine.rows("trades");
 * rows.setLong("ts", 100).setObject("symbol", "ACME").append();
 * engine.close();
 * }</pre>
 *
 * <p>Callers work with rows, in and out: {@link #rows(String)} to write and
 * {@link CompiledQuery#onRow(RowHandler)} to read. Batches and their ownership stay inside the
 * engine. {@link #push(String, Batch)} exists for callers that already hold columnar data and
 * accept managing batches; it is not the main way in.
 *
 * <p>Each query has its own ingest stage, because queries may use different event-time columns, so
 * a pushed batch is copied for every reader but one. A query only sees data pushed after it was
 * added. A stream joined with itself is read twice and gets two copies.
 *
 * <p><b>Batching.</b> {@link #rows(String)} writers collect rows into batches, so callers never
 * flush. A batch is sent when it fills, when a watermark is written, and when the engine closes.
 * Results depend only on event time, so when a batch is sent never changes them. A feed that is
 * slow, though, would leave rows waiting until one of those happens; {@link #maxDelay(Duration)}
 * sends a partial batch once it has waited too long, using one background thread.
 *
 * <p>If a stream's late policy is {@code SIDE_OUTPUT}, each query reading it needs its own
 * {@link CompiledQuery#onLateRow(RowHandler) onLateRow}, because lateness depends on the query's
 * event-time column. Call it before pushing data. {@link #rows(String)} gives a writer for pushing
 * single rows.
 *
 * <p>The engine's methods are synchronized, so registering, adding queries and pushing may come
 * from different threads, but data for a stream should be pushed by one thread at a time to keep
 * its order. Stop a query with {@link #stop(CompiledQuery)}; closing it directly would make the
 * next push to its streams fail.
 *
 * <p><b>Failures.</b> A query that fails, whether from an error in the data, a late row under the
 * {@code FAIL} policy or an exception thrown by its handler, is stopped: it gets no more data and
 * does not emit the windows it still holds, because they would be missing rows. Every other query
 * still receives the whole batch. The exception is then thrown to whoever pushed, unchanged, with a
 * suppressed note naming the query; if several queries failed, the others' exceptions are
 * suppressed in the first. The batch has been delivered, so do not push it again.
 * {@link CompiledQuery#failure()} tells which queries failed.
 */
public final class Engine implements AutoCloseable {

    private final Catalog catalog = new Catalog();
    private final Map<String, StreamDef> streams = new HashMap<>();
    private final Map<String, List<Reader>> readers = new HashMap<>();
    // In the order the queries were added, which a checkpoint depends on. CompiledQuery has no equals,
    // so this compares by identity.
    private final Map<CompiledQuery, Boolean> queries = new LinkedHashMap<>();
    private final List<RowWriter.Control> writers = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> backgroundFailure = new AtomicReference<>();
    private boolean closing;
    private boolean closed;
    private boolean received;
    private boolean restored;
    private ScheduledExecutorService timer;
    private volatile Thread timerThread;

    /** One input of a query, reading one stream. */
    private record Reader(CompiledQuery query, Ingest input) {}

    /** Creates an engine with no streams and no queries. */
    public Engine() {}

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
     * @throws dev.leat.query.SqlSyntaxException if the text is not valid SQL for the language
     * @throws QueryException if the query does not fit the registered streams or breaks a static rule
     * @throws IllegalStateException if the engine is closed
     */
    public synchronized CompiledQuery query(String sql) {
        checkOpen();
        CompiledQuery query = QueryCompiler.compile(sql, catalog);
        List<String> names = query.inputStreams();
        List<String> aliases = query.inputAliases();
        for (int i = 0; i < names.size(); i++) {
            readers.get(names.get(i)).add(new Reader(query, query.input(aliases.get(i))));
        }
        queries.put(query, Boolean.TRUE);
        return query;
    }

    /**
     * Ends {@code query}, emitting what it still holds, and stops feeding it. Does nothing if it was
     * already stopped, stopped by a failure, or did not come from this engine.
     */
    public synchronized void stop(CompiledQuery query) {
        if (!remove(query)) {
            return;
        }
        try {
            query.close();
        } catch (RuntimeException | Error e) {
            query.failed(e);
            throw e;
        }
    }

    /** Stops feeding {@code query}. Returns false if it was not running. */
    private boolean remove(CompiledQuery query) {
        if (queries.remove(query) == null) {
            return false;
        }
        for (String stream : query.inputStreams()) {
            readers.get(stream).removeIf(reader -> reader.query() == query);
        }
        return true;
    }

    /**
     * Advanced: sends a batch of {@code stream} to every query that reads it, for callers that
     * already hold columnar data. Most callers use {@link #rows(String)} instead. The engine takes
     * the batch: do not use it afterwards. With no readers it is just released.
     *
     * <p>If a query fails on the batch, that query is stopped, the others still receive it, and the
     * query's exception is then thrown.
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
        received = true;
        if (!def.schema().equals(batch.schema())) {
            throw new SchemaException("batch schema " + batch.schema() + " differs from stream '" + stream
                    + "' schema " + def.schema());
        }
        Throwable error = deliver(List.copyOf(readers.get(stream)), batch);
        // Only now, so that an earlier failure in the background does not cost this batch.
        if (Thread.currentThread() != timerThread) {
            error = combine(error, takeBackgroundFailure());
        }
        rethrow(error);
    }

    /**
     * Gives {@code batch} to every reader, stopping the queries that fail on it. Returns what they
     * threw, or null. {@code to} is a copy, because a failure or a handler can stop queries meanwhile.
     */
    private Throwable deliver(List<Reader> to, Batch batch) {
        Throwable error = null;
        boolean taken = false;
        for (int i = 0; i < to.size(); i++) {
            Reader reader = to.get(i);
            if (!queries.containsKey(reader.query())) {
                continue;
            }
            // The last reader takes the batch itself, the others a copy.
            taken = i == to.size() - 1;
            try {
                reader.input().onBatch(taken ? batch : batch.copy());
            } catch (RuntimeException | Error e) {
                remove(reader.query());
                reader.query().failed(e);
                error = combine(error, e);
            }
        }
        if (!taken) {
            batch.release();
        }
        return error;
    }

    /** Returns {@code first} with {@code next} suppressed in it, or whichever is not null. */
    private static Throwable combine(Throwable first, Throwable next) {
        if (first == null) {
            return next;
        }
        // Handlers may throw one shared exception, and an exception cannot suppress itself.
        if (next != null && next != first) {
            first.addSuppressed(next);
        }
        return first;
    }

    /** Throws {@code error}, which is unchecked, unless it is null. */
    private static void rethrow(Throwable error) {
        if (error instanceof Error e) {
            throw e;
        }
        if (error != null) {
            throw (RuntimeException) error;
        }
    }

    /**
     * Returns a writer that pushes single rows into {@code stream}, as if by {@link #push}. The
     * writer collects rows into batches of the stream's batch size and the engine sends them on: when
     * a batch fills, when a watermark is written, when the engine closes, and, if set, after
     * {@link #maxDelay(Duration)}. Source watermarks written with it reach every reading query.
     *
     * @throws IllegalArgumentException if the stream is not registered
     */
    public synchronized RowWriter rows(String stream) {
        StreamDef def = streams.get(stream);
        if (def == null) {
            throw new IllegalArgumentException("no stream called '" + stream + "'");
        }
        return new RowWriter(batch -> push(stream, batch), def.schema(), def.ingest().batchSize(), writers::add);
    }

    /**
     * Returns a writer that takes records of {@code type} for {@code stream}, so a row is written with
     * {@code writer.append(new Trade(...))}. The record's columns, from
     * {@link dev.leat.batch.Schema#of(Class)}, must be the stream's. Batching works as for
     * {@link #rows(String)}.
     *
     * @throws IllegalArgumentException if the stream is not registered
     * @throws dev.leat.batch.SchemaException if the record does not match the stream's columns
     */
    public <T extends Record> RecordWriter<T> writer(String stream, Class<T> type) {
        return RecordWriter.of(rows(stream), type);
    }

    /**
     * Makes the engine send a writer's partial batch once its oldest row has waited {@code delay},
     * so a slow feed does not sit unseen until a batch fills. Off by default. A batch is checked
     * about twice per {@code delay}, so rows may wait up to half as long again. It starts one daemon
     * thread, stopped by {@link #close()}.
     *
     * <p>This makes the moment of delivery depend on the clock, so repeated runs may split batches
     * differently. Results do not change, because they depend only on event time. A failure on the
     * background thread, such as a late row under the {@code FAIL} policy, is thrown from the next
     * {@code push}, once its batch has been delivered, or from {@code close}.
     *
     * @throws IllegalArgumentException if {@code delay} is not positive
     * @throws IllegalStateException if the delay was already set or the engine is closed
     */
    public synchronized Engine maxDelay(Duration delay) {
        checkOpen();
        if (delay.isNegative() || delay.isZero()) {
            throw new IllegalArgumentException("max delay must be positive: " + delay);
        }
        if (timer != null) {
            throw new IllegalStateException("max delay is already set");
        }
        long nanos = delay.toNanos();
        long period = Math.max(TimeUnit.MILLISECONDS.toNanos(1), nanos / 2);
        timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "leat-engine-flush");
            thread.setDaemon(true);
            timerThread = thread;
            return thread;
        });
        timer.scheduleWithFixedDelay(() -> flushOlderThan(nanos), period, period, TimeUnit.NANOSECONDS);
        return this;
    }

    private void flushOlderThan(long nanos) {
        for (RowWriter.Control writer : writers) {
            try {
                writer.flushIfOlderThan(nanos);
            } catch (RuntimeException | Error e) {
                // Also an Error: one that escaped would end the timer without a word.
                backgroundFailure.accumulateAndGet(e, Engine::combine);
            }
        }
    }

    /** Returns what went wrong in the background since the last call, or null. */
    private RuntimeException takeBackgroundFailure() {
        Throwable failure = backgroundFailure.getAndSet(null);
        return failure == null ? null : new IllegalStateException("sending a delayed batch failed", failure);
    }

    /**
     * Writes a checkpoint: the state of every running query, so that an engine set up the same way
     * can {@link #restore} it and carry on. See {@code docs/checkpointing.md}.
     *
     * <p>Rows already written with {@link #rows(String)} or {@link #writer(String, Class)} are sent
     * first. The engine then pauses pushes only while the state is copied, not while it is written
     * to {@code out}, which is flushed but not closed.
     *
     * <p>A checkpoint holds everything that was pushed before the call. For the position that the
     * caller records alongside it to be exact, nothing may be written to the engine at the same
     * time: call this from the thread that feeds it, or pause the feeders.
     *
     * <p>A query that was stopped, by {@link #stop} or by a failure, is not in the checkpoint, so
     * restore it into an engine without that query.
     *
     * @throws CheckpointException {@code C303} if a value in a query's state is of a class a
     *     checkpoint cannot hold
     * @throws IOException if writing to {@code out} fails
     * @throws IllegalStateException if the engine is closed
     */
    public void checkpoint(OutputStream out) throws IOException {
        Objects.requireNonNull(out, "out");
        synchronized (this) {
            checkOpen();
        }
        // Writers first, and without holding this lock, as in close().
        for (RowWriter.Control writer : writers) {
            writer.flush();
        }
        byte[] bytes;
        synchronized (this) {
            checkOpen();
            bytes = Checkpoints.write(new ArrayList<>(streams.values()), new ArrayList<>(queries.keySet()));
        }
        out.write(bytes);
        out.flush();
    }

    /**
     * Loads a checkpoint written by {@link #checkpoint} into this engine. The engine must be set up
     * exactly as the one that wrote it: the same streams, with the same columns and settings, and
     * the same queries, added in the same order, with the same SQL text. Attach result callbacks as
     * usual. Call this before writing any data, then push the events that followed the checkpoint.
     *
     * <p>The whole checkpoint is read and checked before the engine is changed, so a checkpoint that
     * is damaged or does not match leaves the engine as it was.
     *
     * @throws CheckpointException {@code C301} if the checkpoint does not match this engine,
     *     {@code C302} if it is damaged or not a checkpoint, or {@code C304} if this engine already
     *     received data or was already restored
     * @throws IOException if reading from {@code in} fails
     * @throws IllegalStateException if the engine is closed
     */
    public void restore(InputStream in) throws IOException {
        Objects.requireNonNull(in, "in");
        byte[] data = in.readAllBytes();
        synchronized (this) {
            checkOpen();
            if (received || restored) {
                throw new CheckpointException("C304", received
                        ? "this engine already received data, so it cannot be restored"
                        : "this engine was already restored");
            }
            Checkpoints.read(data, new ArrayList<>(streams.values()), new ArrayList<>(queries.keySet()));
            restored = true;
        }
    }

    /**
     * Sends what the writers still hold, then ends every query, emitting what each still holds.
     * Closing twice does nothing.
     *
     * <p>If a query fails while it ends, the others still end and emit what they hold, and the
     * exception is thrown once everything is closed.
     */
    @Override
    public void close() {
        synchronized (this) {
            if (closing) {
                return;
            }
            closing = true;
        }
        // Writers first, and without holding this lock: a writer takes its own lock and then ours
        // when it sends a batch, so taking ours first could deadlock.
        Throwable error = null;
        for (RowWriter.Control writer : writers) {
            try {
                writer.flush();
            } catch (RuntimeException | Error e) {
                error = combine(error, e);
            }
        }
        ScheduledExecutorService stopTimer;
        synchronized (this) {
            closed = true;
            for (CompiledQuery query : new ArrayList<>(queries.keySet())) {
                try {
                    query.close();
                } catch (RuntimeException | Error e) {
                    query.failed(e);
                    error = combine(error, e);
                }
            }
            queries.clear();
            readers.values().forEach(List::clear);
            stopTimer = timer;
        }
        if (stopTimer != null) {
            stopTimer.shutdownNow();
        }
        rethrow(combine(error, takeBackgroundFailure()));
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }
}
