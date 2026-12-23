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

import dev.leat.batch.Schema;

/**
 * Groups events by key and by fixed, non-overlapping time window, and emits one aggregate row per
 * group when its window is complete.
 *
 * <p>Windows are {@code [k * size, (k + 1) * size)}, aligned to time zero. An event belongs to the
 * window that contains its sync time. Each window is tracked per key, and a window with no events
 * never produces a row.
 *
 * <p><b>When rows come out.</b> A window is emitted when a watermark reaches its end: the stream
 * has then promised that no more events before that time will arrive. Nothing is emitted earlier,
 * and a window that never gets such a watermark is never emitted. The end of the stream, a
 * watermark at {@link dev.leat.time.Validity#FOREVER}, emits every window that is still open,
 * including partial ones. Rows of earlier windows come before rows of later windows; within one
 * window they are in the order their keys first appeared.
 *
 * <p><b>Output.</b> Each row is an {@code INTERVAL} event whose validity is the window, so its sync
 * time is {@code window_start}. The payload columns are the grouping keys, then the aggregates in
 * the order they were added, then {@code window_start} and {@code window_end} as {@code LONG}
 * columns. The operator also sends its own watermarks, the latest start a future window could
 * have, so the output stays in sync-time order for the next operator. Input watermarks are
 * consumed.
 *
 * <p><b>Input.</b> Only {@code INTERVAL} rows are accepted, and only their sync time is used.
 * Filtered rows are skipped. An event behind the latest input watermark breaks the stream's
 * promise and fails with {@link IllegalStateException}.
 *
 * <p>Build one with {@link #from(Schema)}:
 *
 * <pre>{@code
 * TumblingAggregate agg = TumblingAggregate.from(trades)
 *     .size(10)
 *     .groupBy("symbol")
 *     .count("n")
 *     .sum("total", "qty")
 *     .build();
 * }</pre>
 *
 * <p>Aggregates: {@code count} gives a {@code LONG}; {@code sum} gives a {@code LONG} for {@code INT}
 * and {@code LONG} columns and a {@code DOUBLE} for {@code DOUBLE}; {@code avg} gives a {@code DOUBLE} for any numeric column;
 * {@code min} and {@code max} keep the column's type, and also accept {@code String} columns (compared
 * with {@code String.compareTo}, giving a {@code String} column). {@code sum} and {@code avg} need
 * numeric columns. An operator instance is used by one thread
 * at a time.
 */
public final class TumblingAggregate extends FixedWindowAggregate {

    private TumblingAggregate(AggregateSpec spec, long size) {
        super(spec, size, size);
    }

    /** Starts building a tumbling aggregate over batches with the given input schema. */
    public static Builder from(Schema inputSchema) {
        return new Builder(inputSchema);
    }

    /** Collects the settings of a {@link TumblingAggregate}. */
    public static final class Builder extends AggregateBuilder<Builder> {

        private long size;

        private Builder(Schema input) {
            super(input);
        }

        @Override
        Builder self() {
            return this;
        }

        /**
         * Sets the window size in ticks.
         *
         * @throws IllegalArgumentException if {@code ticks} is not positive
         */
        public Builder size(long ticks) {
            if (ticks <= 0) {
                throw new IllegalArgumentException("window size must be positive: " + ticks);
            }
            this.size = ticks;
            return this;
        }

        /**
         * Builds the operator.
         *
         * @throws IllegalStateException if the window size was not set
         * @throws IllegalArgumentException if two output columns share a name
         */
        public TumblingAggregate build() {
            if (size == 0) {
                throw new IllegalStateException("window size is not set");
            }
            return new TumblingAggregate(spec(), size);
        }
    }
}
