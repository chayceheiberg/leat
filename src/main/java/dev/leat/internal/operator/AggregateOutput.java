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
package dev.leat.internal.operator;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.time.EventKind;
import java.util.List;
import java.util.function.Consumer;

/**
 * Builds the output batches of a windowed aggregate and sends them downstream through {@code sink}.
 * Rows are added one at a time; a full batch is sent on its own, and {@link #flush()} sends the
 * partly filled one at the end of each input batch.
 */
final class AggregateOutput {

    private final AggregateSpec spec;
    private final Consumer<Batch> sink;
    private final BatchPool pool;
    private Batch current;

    AggregateOutput(AggregateSpec spec, Consumer<Batch> sink) {
        this.spec = spec;
        this.sink = sink;
        this.pool = new BatchPool(spec.outputSchema, spec.batchSize, 4);
    }

    /** Appends one result row: the window {@code [start, end)}, its key, and its aggregates. */
    void writeWindow(long start, long end, List<Object> key, AggregateSpec.State state) {
        Batch out = writable();
        int row = out.add(EventKind.INTERVAL, start, end);
        int col = 0;
        for (int k = 0; k < spec.keyTypes.length; k++) {
            Object v = key.get(k);
            if (v == null) {
                out.column(col).nulls().set(row); // a null key; the value slot is meaningless
                col++;
                continue;
            }
            if (spec.keyNullable[k]) {
                out.column(col).nulls().clear(row);
            }
            switch (spec.keyTypes[k]) {
                case LONG -> out.longColumn(col).values()[row] = (Long) v;
                case INT -> out.intColumn(col).values()[row] = (Integer) v;
                case DOUBLE -> out.doubleColumn(col).values()[row] = (Double) v;
                case BOOLEAN -> out.booleanColumn(col).values()[row] = (Boolean) v;
                case OBJECT -> out.objectColumn(col).values()[row] = v;
            }
            col++;
        }
        for (int i = 0; i < spec.aggs.length; i++) {
            if (spec.aggs[i].nullableOutput()) {
                boolean isNull = spec.aggs[i].isNullResult(state, i);
                out.column(col).nulls().set(row, isNull);
                if (isNull) {
                    col++;
                    continue;
                }
            }
            switch (spec.aggs[i].output) {
                case LONG -> out.longColumn(col).values()[row] = state.longs[i];
                case INT -> out.intColumn(col).values()[row] = (int) state.longs[i];
                case DOUBLE -> out.doubleColumn(col).values()[row] = spec.aggs[i].doubleResult(state, i);
                case OBJECT -> out.objectColumn(col).values()[row] = state.objects[i];
                default -> throw new IllegalStateException("unexpected aggregate type " + spec.aggs[i].output);
            }
            col++;
        }
        out.longColumn(col).values()[row] = start;
        out.longColumn(col + 1).values()[row] = end;
    }

    /** Appends a watermark row. */
    void writeWatermark(long time) {
        writable().add(EventKind.WATERMARK, time, 0);
    }

    /** Sends the batch being filled, if it has any rows. */
    void flush() {
        if (current != null) {
            Batch out = current;
            current = null;
            if (out.count() > 0) {
                sink.accept(out);
            } else {
                out.release();
            }
        }
    }

    /** Returns the batch being filled, with room for one more row, sending a full one first. */
    private Batch writable() {
        if (current != null && current.isFull()) {
            Batch full = current;
            current = null;
            sink.accept(full);
        }
        if (current == null) {
            current = pool.acquire();
        }
        return current;
    }
}
