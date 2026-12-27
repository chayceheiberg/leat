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
import dev.leat.batch.Schema;
import dev.leat.internal.checkpoint.Stateful;
import dev.leat.operator.Operator;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The shared engine of {@link TumblingAggregate} and {@link HoppingAggregate}: windows of a fixed
 * {@code size} that start at every multiple of {@code slide}. A tumbling window is the case where
 * the slide equals the size.
 *
 * <p>An event belongs to every window that contains its sync time: those starting at a multiple of
 * the slide, after {@code t - size} and no later than {@code t}. Windows are emitted in start order,
 * each once, when a watermark reaches its end.
 *
 * <p>Output watermarks: a window that is not yet emitted ends after the input watermark {@code W},
 * so it starts after {@code W - size}. The earliest such start is the next multiple of the slide
 * above {@code W - size}, and that is the promise passed on.
 */
abstract class FixedWindowAggregate extends Operator implements Stateful {

    private final long size;
    private final long slide;
    private final AggregateSpec spec;
    private final AggregateOutput output;
    private final TreeMap<Long, Map<List<Object>, AggregateSpec.State>> open = new TreeMap<>();
    private long inputWatermark = Long.MIN_VALUE;
    private long outputWatermark = Long.MIN_VALUE;

    FixedWindowAggregate(AggregateSpec spec, long size, long slide) {
        this.spec = spec;
        this.size = size;
        this.slide = slide;
        this.output = new AggregateOutput(spec, this::emit);
    }

    @Override
    public final String kind() {
        return "fixed-window-aggregate";
    }

    @Override
    public final void saveState(DataOutput out) throws IOException {
        out.writeLong(inputWatermark);
        out.writeLong(outputWatermark);
        out.writeInt(open.size());
        for (Map.Entry<Long, Map<List<Object>, AggregateSpec.State>> window : open.entrySet()) {
            out.writeLong(window.getKey());
            out.writeInt(window.getValue().size());
            for (Map.Entry<List<Object>, AggregateSpec.State> group : window.getValue().entrySet()) {
                spec.writeKey(out, group.getKey());
                spec.writeState(out, group.getValue());
            }
        }
    }

    @Override
    public final void restoreState(DataInput in) throws IOException {
        if (!open.isEmpty()) {
            throw new IllegalStateException("the aggregate already holds windows");
        }
        inputWatermark = in.readLong();
        outputWatermark = in.readLong();
        int windows = in.readInt();
        for (int w = 0; w < windows; w++) {
            long start = in.readLong();
            int groups = in.readInt();
            if (groups < 0) {
                throw new IOException("negative group count " + groups);
            }
            // Groups are rebuilt in the order they were written, which is their order of first
            // appearance, so results come out in the same order as in an uninterrupted run.
            Map<List<Object>, AggregateSpec.State> window = new LinkedHashMap<>();
            for (int g = 0; g < groups; g++) {
                List<Object> key = spec.readKey(in);
                window.put(key, spec.readState(in));
            }
            open.put(start, window);
        }
    }

    /** Returns the schema of the batches this operator produces. */
    public final Schema outputSchema() {
        return spec.outputSchema;
    }

    @Override
    public final void onBatch(Batch in) {
        try {
            for (int row = 0; row < in.count(); row++) {
                EventKind kind = in.kind(row);
                if (kind == EventKind.WATERMARK) {
                    advance(in.syncTimes()[row]);
                } else if (!in.filtered().get(row)) {
                    if (kind != EventKind.INTERVAL) {
                        throw new IllegalArgumentException("only INTERVAL rows can be windowed, not " + kind);
                    }
                    add(in, row);
                }
            }
            output.flush();
        } finally {
            in.release();
        }
    }

    /** Adds one event to every window that contains it. */
    private void add(Batch in, int row) {
        long t = in.syncTimes()[row];
        if (t < inputWatermark) {
            throw new IllegalStateException("event at " + t + " is behind watermark " + inputWatermark);
        }
        long lastStart = Math.floorDiv(t, slide) * slide;
        if (lastStart > Long.MAX_VALUE - size || t < Long.MIN_VALUE + size) {
            throw new IllegalArgumentException("event time " + t + " is too extreme for a window of " + size);
        }
        long firstStart = (Math.floorDiv(t - size, slide) + 1) * slide;
        List<Object> key = spec.keyOf(in, row);
        for (long start = firstStart; start <= lastStart; start += slide) {
            AggregateSpec.State state = open.computeIfAbsent(start, s -> new LinkedHashMap<>())
                    .computeIfAbsent(key, k -> spec.newState());
            spec.update(state, in, row);
        }
    }

    /** Handles an input watermark: emits every window it completes, then our own watermark. */
    private void advance(long watermark) {
        if (watermark <= inputWatermark) {
            return;
        }
        inputWatermark = watermark;
        boolean end = watermark == Validity.FOREVER;
        while (!open.isEmpty() && (end || open.firstKey() + size <= watermark)) {
            Map.Entry<Long, Map<List<Object>, AggregateSpec.State>> window = open.pollFirstEntry();
            long start = window.getKey();
            for (Map.Entry<List<Object>, AggregateSpec.State> group : window.getValue().entrySet()) {
                output.writeWindow(start, start + size, group.getKey(), group.getValue());
            }
        }
        long promise;
        if (end) {
            promise = Validity.FOREVER;
        } else if (watermark < Long.MIN_VALUE + size) {
            return;
        } else {
            promise = (Math.floorDiv(watermark - size, slide) + 1) * slide;
        }
        if (promise > outputWatermark) {
            output.writeWatermark(promise);
            outputWatermark = promise;
        }
    }
}
