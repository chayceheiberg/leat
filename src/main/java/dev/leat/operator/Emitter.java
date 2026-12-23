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
 * Something that sends batches to one downstream receiver.
 *
 * <p>This is the output half of an operator. {@link Operator} adds a single input to it. An operator
 * with several inputs, such as a union, extends this class directly and exposes one
 * {@link Receiver} per input.
 */
public abstract class Emitter {

    private Receiver downstream;

    /** For subclasses. */
    protected Emitter() {}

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
