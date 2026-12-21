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
 * Base class for an operator: it receives batches and passes results to one downstream receiver.
 *
 * <p>Operators are push-based. An operator is driven by its upstream calling {@link #onBatch}, and
 * calls {@link #emit} to send output on. An operator instance is used by one thread at a time.
 */
public abstract class Operator implements Receiver {

    private Receiver downstream;

    /**
     * Sets where this operator sends its output, and returns {@code next} so calls can be chained:
     * {@code where.connect(select).connect(sink)}.
     */
    public final <R extends Receiver> R connect(R next) {
        this.downstream = next;
        return next;
    }

    /**
     * Sends a batch downstream, giving up ownership of it.
     *
     * @throws IllegalStateException if nothing is connected
     */
    protected final void emit(Batch batch) {
        if (downstream == null) {
            throw new IllegalStateException(getClass().getSimpleName() + " has no downstream receiver");
        }
        downstream.onBatch(batch);
    }
}
