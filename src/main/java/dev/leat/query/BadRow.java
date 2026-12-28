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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A row that a query skipped because computing with it failed, such as by dividing by zero. See
 * {@link CompiledQuery#onBadRow(Consumer)}. It is a copy, so it stays valid after the handler
 * returns.
 *
 * @param eventTime the row's event time in ticks. For a group of a windowed query, the start of the
 *     window.
 * @param values the row's values by column name, in column order. Nulls are included.
 * @param error what went wrong
 */
public record BadRow(long eventTime, Map<String, Object> values, QueryRuntimeException error) {

    /** Copies {@code values}. */
    public BadRow {
        // Not Map.copyOf, which refuses nulls and forgets the order.
        values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }
}
