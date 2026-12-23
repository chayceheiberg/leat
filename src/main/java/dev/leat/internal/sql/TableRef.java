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

package dev.leat.internal.sql;

import java.util.Objects;
import java.util.Optional;

/**
 * A stream in the {@code FROM} clause.
 *
 * @param stream the registered stream name
 * @param alias the alias, if written
 * @param timestampColumn the column named by {@code USE TIMESTAMP}, if written
 */
public record TableRef(String stream, Optional<String> alias, Optional<String> timestampColumn) {

    /** Checks the parts are present. */
    public TableRef {
        Objects.requireNonNull(stream, "stream");
        Objects.requireNonNull(alias, "alias");
        Objects.requireNonNull(timestampColumn, "timestampColumn");
    }

    /** Returns the name columns are qualified with: the alias, or else the stream name. */
    public String effectiveAlias() {
        return alias.orElse(stream);
    }
}
