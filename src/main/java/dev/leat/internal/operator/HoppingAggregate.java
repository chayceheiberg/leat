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
 * Like {@link TumblingAggregate}, but windows overlap: a window of {@code size} ticks starts at
 * every multiple of {@code slide}, so an event belongs to every window that contains its time.
 *
 * <p>With size 10 and slide 5, an event at time 12 is in {@code [5, 15)} and {@code [10, 20)}, and
 * is counted once in each. The slide must be positive and at most the size, so no event falls in a
 * gap between windows. Everything else, including when rows come out, the output columns and the
 * watermarks, works as for {@link TumblingAggregate}. Rows are emitted in window-start order, each
 * window once, when a watermark reaches its end.
 *
 * <p>Each event updates {@code ceil(size / slide)} windows, so a small slide over a large size
 * costs that much more work and state per event.
 *
 * <pre>{@code
 * HoppingAggregate agg = HoppingAggregate.from(trades).size(10).slide(5).count("n").build();
 * }</pre>
 */
public final class HoppingAggregate extends FixedWindowAggregate {

    private HoppingAggregate(AggregateSpec spec, long size, long slide) {
        super(spec, size, slide);
    }

    /** Starts building a hopping aggregate over batches with the given input schema. */
    public static Builder from(Schema inputSchema) {
        return new Builder(inputSchema);
    }

    /** Collects the settings of a {@link HoppingAggregate}. */
    public static final class Builder extends AggregateBuilder<Builder> {

        private long size;
        private long slide;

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
         * Sets how far apart window starts are, in ticks.
         *
         * @throws IllegalArgumentException if {@code ticks} is not positive
         */
        public Builder slide(long ticks) {
            if (ticks <= 0) {
                throw new IllegalArgumentException("window slide must be positive: " + ticks);
            }
            this.slide = ticks;
            return this;
        }

        /**
         * Builds the operator.
         *
         * @throws IllegalStateException if the size or slide was not set
         * @throws IllegalArgumentException if the slide is larger than the size, or two output
         *     columns share a name
         */
        public HoppingAggregate build() {
            if (size == 0 || slide == 0) {
                throw new IllegalStateException("window size and slide must both be set");
            }
            if (slide > size) {
                throw new IllegalArgumentException("slide " + slide + " must not exceed size " + size);
            }
            return new HoppingAggregate(spec(), size, slide);
        }
    }
}
