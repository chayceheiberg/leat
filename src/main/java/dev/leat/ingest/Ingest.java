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
package dev.leat.ingest;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.operator.Operator;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;

/**
 * The first operator of a pipeline. It turns raw rows into what every other operator expects:
 * point events in sync-time order, followed by watermarks that say how far time has progressed.
 *
 * <p>Input batches carry the stream's payload. {@code Ingest} ignores their time columns and
 * kinds, and reads the event time from one payload column, which must be {@code LONG} or
 * {@code INT}. Each row becomes an {@code INTERVAL} event of one tick, {@code [t, t + 1)}.
 *
 * <p><b>Ordering.</b> Rows may arrive up to {@code slack} ticks out of order. They wait in a
 * buffer and are released in time order, and rows with equal times keep their arrival order.
 *
 * <p><b>Watermarks.</b> The watermark is the highest event time seen minus the slack. It only moves
 * forward, and it is sent in order with the events, as a {@code WATERMARK} row, whenever it
 * advances during a call to {@link #onBatch}. A row is released once the watermark has passed it.
 * The watermark depends only on the data, never on the clock, so replaying the same input gives
 * the same output.
 *
 * <p><b>Late rows.</b> A row whose time is behind the current watermark can no longer be placed in
 * order. It is dropped and counted, or it fails the stream, depending on {@link LatePolicy}. A row
 * exactly at the watermark is not late.
 *
 * <p><b>End of stream.</b> {@link #close()} releases every buffered row and sends a final watermark
 * at {@link Validity#FOREVER}. The input batch is released as soon as its rows are read.
 *
 * <p><b>Threads.</b> Feed an {@code Ingest} from one thread at a time, in the order you want the rows
 * handled: several producers pushing into one stage would interleave arbitrarily and eat into the
 * slack, so merge them into one thread or queue first. {@link #onBatch} and {@link #close()} are
 * synchronized, so closing from another thread, for example at shutdown, is safe. Downstream
 * operators run on the calling thread while the lock is held. {@link #lateCount()} may be read from
 * any thread.
 *
 * <p>Input rows that are filtered out are skipped. An input row of kind {@code WATERMARK} is an
 * error, because watermarks are generated here. An event time of {@link Long#MAX_VALUE} is
 * rejected, since the one-tick interval would overflow.
 */
public final class Ingest extends Operator implements AutoCloseable {

    private final Schema schema;
    private final int timeColumn;
    private final boolean timeIsInt;
    private final long slack;
    private final LatePolicy latePolicy;
    private final BatchPool pool;
    private final ReorderBuffer buffer;

    private boolean seen;
    private long maxSeen;
    private long lastWatermark = Long.MIN_VALUE;
    private volatile long lateCount;
    private boolean closed;

    /**
     * Creates an ingest stage.
     *
     * @param schema the payload schema of the input, and of the output
     * @param timeColumnName the name of the column holding event time, a {@code LONG} or {@code INT}
     * @param settings slack, late policy and batch size
     * @throws IllegalArgumentException if the schema is null
     * @throws SchemaException if the column is missing or not a long or int
     */
    public Ingest(Schema schema, String timeColumnName, IngestSettings settings) {
        if (schema == null) {
            throw new IllegalArgumentException("schema is required");
        }
        int index = schema.indexOf(timeColumnName);
        ColumnType type = schema.type(index);
        if (type != ColumnType.LONG && type != ColumnType.INT) {
            throw new SchemaException("time column '" + timeColumnName + "' must be LONG or INT, not " + type);
        }
        this.schema = schema;
        this.timeColumn = index;
        this.timeIsInt = type == ColumnType.INT;
        this.slack = settings.slack();
        this.latePolicy = settings.latePolicy();
        this.pool = new BatchPool(schema, settings.batchSize(), 4);
        this.buffer = new ReorderBuffer(schema, settings.batchSize());
    }

    /** Returns how many rows were dropped for arriving late. */
    public long lateCount() {
        return lateCount;
    }

    @Override
    public synchronized void onBatch(Batch raw) {
        try {
            if (closed) {
                throw new IllegalStateException("ingest is closed");
            }
            if (!schema.equals(raw.schema())) {
                throw new SchemaException("batch schema " + raw.schema() + " differs from the ingest schema " + schema);
            }
            for (int row = 0; row < raw.count(); row++) {
                if (raw.filtered().get(row)) {
                    continue;
                }
                if (raw.kind(row) == EventKind.WATERMARK) {
                    throw new IllegalArgumentException("raw input must not contain watermarks (row " + row + ")");
                }
                long t = timeOf(raw, row);
                if (t == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("event time " + t + " is too large");
                }
                if (seen && t < watermark()) {
                    if (latePolicy == LatePolicy.FAIL) {
                        throw new LateEventException(t, watermark());
                    }
                    lateCount++;
                    continue;
                }
                buffer.add(t, raw, row);
                if (!seen || t > maxSeen) {
                    maxSeen = t;
                    seen = true;
                }
            }
            if (seen) {
                release(watermark());
            }
        } finally {
            raw.release();
        }
    }

    /**
     * Ends the stream: sends every buffered row in order, then a watermark at
     * {@link Validity#FOREVER}. Closing twice does nothing.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        release(Validity.FOREVER);
    }

    /** Returns the current watermark: highest time seen minus the slack, or the minimum if none. */
    private long watermark() {
        if (!seen || maxSeen < Long.MIN_VALUE + slack) {
            return Long.MIN_VALUE;
        }
        return maxSeen - slack;
    }

    private long timeOf(Batch raw, int row) {
        return timeIsInt ? raw.intColumn(timeColumn).values()[row] : raw.longColumn(timeColumn).values()[row];
    }

    /**
     * Sends every buffered row with time below {@code watermark}, in order, then the watermark
     * itself if it advances. At {@link Validity#FOREVER} every row goes.
     */
    private void release(long watermark) {
        if (watermark <= lastWatermark) {
            return;
        }
        Batch out = null;
        while (!buffer.isEmpty() && buffer.peekTime() < watermark) {
            out = writable(out);
            long t = buffer.peekTime();
            int row = out.add(EventKind.INTERVAL, t, t + 1);
            buffer.popInto(out, row);
        }
        out = writable(out);
        out.add(EventKind.WATERMARK, watermark, 0);
        lastWatermark = watermark;
        emit(out);
    }

    /** Returns a batch with room for one more row, sending a full one on first. */
    private Batch writable(Batch out) {
        if (out == null) {
            return pool.acquire();
        }
        if (out.isFull()) {
            emit(out);
            return pool.acquire();
        }
        return out;
    }
}
