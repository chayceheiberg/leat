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

/**
 * A bound, typed expression that can be evaluated for one row of a batch. Which {@code eval} method
 * applies depends on the type:
 * <ul>
 *   <li>{@code evalLong}: {@code INT}, {@code LONG}, {@code TIMESTAMP}, {@code INTERVAL}
 *   <li>{@code evalDouble}: {@code DOUBLE}, and any integral type, widened
 *   <li>{@code evalBool}: {@code BOOLEAN}
 *   <li>{@code evalObj}: {@code STRING} and {@code OBJECT}
 * </ul>
 * Evaluating reads the batch's columns directly, so no values are boxed.
 */
abstract class Node {

    abstract SqlType type();

    long evalLong(Batch b, int row) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " is not integral");
    }

    double evalDouble(Batch b, int row) {
        return (double) evalLong(b, row);
    }

    boolean evalBool(Batch b, int row) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " is not boolean");
    }

    Object evalObj(Batch b, int row) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " is not an object");
    }
}
