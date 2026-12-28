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

import dev.leat.internal.operator.RowErrors;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Where one query's bad rows go. Its operators share it, and the handler may be set after they are built. */
final class BadRows {

    private Consumer<? super BadRow> handler;

    void handler(Consumer<? super BadRow> newHandler) {
        this.handler = newHandler;
    }

    /**
     * Returns the hook for an operator whose input columns are to be reported as {@code names}, where
     * a null leaves a column out. If two columns share a name the first is reported.
     */
    RowErrors reportedAs(List<String> names) {
        return (batch, row, error) -> {
            // Only errors in the data. Anything else is a bug, and skipping rows would hide it.
            if (handler == null || !(error instanceof QueryRuntimeException cause)) {
                return false;
            }
            Map<String, Object> values = new LinkedHashMap<>();
            for (int c = 0; c < names.size(); c++) {
                if (names.get(c) != null && !values.containsKey(names.get(c))) {
                    values.put(names.get(c), Row.value(batch, c, row));
                }
            }
            handler.accept(new BadRow(batch.syncTimes()[row], values, cause));
            return true;
        };
    }
}
