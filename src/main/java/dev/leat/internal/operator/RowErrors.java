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

/** Decides what happens to a row for which an expression threw. */
@FunctionalInterface
public interface RowErrors {

    /** Skips nothing, so every error ends the query. */
    RowErrors FAIL = (batch, row, error) -> false;

    /**
     * Returns true to leave {@code row} of {@code batch} out and carry on, or false to have
     * {@code error} thrown.
     */
    boolean skip(Batch batch, int row, RuntimeException error);
}
