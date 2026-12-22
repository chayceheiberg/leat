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
package dev.leat.operator;

import dev.leat.batch.Batch;

/**
 * Something that accepts batches: an operator, or the end of a pipeline.
 *
 * <p>This is the only way data moves between operators. Watermarks are not a separate call; they
 * are rows of kind {@link dev.leat.time.EventKind#WATERMARK} inside the batch, so the order of
 * events and watermarks is always the order of the rows. The end of a stream is a final watermark
 * at {@link dev.leat.time.Validity#FOREVER}.
 *
 * <p><b>Ownership.</b> A receiver owns a batch from the moment {@code onBatch} is called. It may
 * modify the batch, pass it on, or keep it, and the sender must not touch it again.
 *
 * <p><b>Release.</b> Whoever ends a batch's life calls {@link Batch#release()}: an operator that
 * drops a batch or replaces it with a new one, or the final receiver once it has read the results.
 * Releasing returns the batch to its pool for reuse. Using a batch after releasing it is a bug.
 * A batch that is never released is not leaked; it is just garbage collected instead of reused.
 */
@FunctionalInterface
public interface Receiver {

    /** Accepts a batch. The receiver takes ownership of it. */
    void onBatch(Batch batch);
}
