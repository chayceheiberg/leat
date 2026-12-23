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

/**
 * How a stream is ingested.
 *
 * @param slack how many ticks out of order rows may arrive. The watermark trails the highest event
 *     time seen by this much, unless the source promises a later watermark.
 *     Zero means input must already be in order.
 * @param latePolicy what to do with a row that arrives behind the watermark: drop it, fail, or send
 *     it to a side output (which must then be set with {@link Ingest#lateOutput})
 * @param batchSize the row capacity of the batches {@link Ingest} emits
 */
public record IngestSettings(long slack, LatePolicy latePolicy, int batchSize) {

    /** The default batch size. */
    public static final int DEFAULT_BATCH_SIZE = 1024;

    /** Validates the settings. */
    public IngestSettings {
        if (slack < 0) {
            throw new IllegalArgumentException("slack must not be negative: " + slack);
        }
        if (latePolicy == null) {
            throw new IllegalArgumentException("latePolicy is required");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
        }
    }

    /** Returns slack 0, {@link LatePolicy#DROP}, and the default batch size. */
    public static IngestSettings defaults() {
        return new IngestSettings(0, LatePolicy.DROP, DEFAULT_BATCH_SIZE);
    }

    /** Returns a copy with a different slack. */
    public IngestSettings withSlack(long newSlack) {
        return new IngestSettings(newSlack, latePolicy, batchSize);
    }

    /** Returns a copy with a different late policy. */
    public IngestSettings withLatePolicy(LatePolicy newPolicy) {
        return new IngestSettings(slack, newPolicy, batchSize);
    }

    /** Returns a copy with a different batch size. */
    public IngestSettings withBatchSize(int newSize) {
        return new IngestSettings(slack, latePolicy, newSize);
    }
}
