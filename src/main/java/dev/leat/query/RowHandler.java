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

/**
 * Receives the rows of a query's result, or its late rows. Most callers pass a lambda:
 *
 * <pre>{@code
 * query.onRow(row -> System.out.println(row.getString("symbol")));
 * }</pre>
 *
 * Implement the interface instead to also hear watermarks.
 */
@FunctionalInterface
public interface RowHandler {

    /**
     * Called for each row, in event-time order for results. The row is valid only until this method
     * returns; see {@link Row}.
     */
    void onRow(Row row);

    /**
     * Called when the result stream promises that no later row will have an event time below
     * {@code time}. A windowed query uses it to say a window is final. The default ignores it.
     */
    default void onWatermark(long time) {}
}
