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

import dev.leat.batch.Schema;
import dev.leat.ingest.IngestSettings;
import java.util.Objects;
import java.util.Optional;

/**
 * A registered stream: its columns, what a tick means, which column holds event time unless a
 * query says otherwise, and how it is ingested. Stream registration is done in Java, not in SQL.
 *
 * @param name the name queries use in {@code FROM}
 * @param schema the payload columns
 * @param tickUnit what one tick stands for
 * @param defaultTimeColumn the event-time column to use when a query has no {@code USE TIMESTAMP}
 * @param ingest slack, late policy and batch size
 */
public record StreamDef(
        String name, Schema schema, TickUnit tickUnit, Optional<String> defaultTimeColumn, IngestSettings ingest) {

    /** Validates the definition. */
    public StreamDef {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(tickUnit, "tickUnit");
        Objects.requireNonNull(defaultTimeColumn, "defaultTimeColumn");
        Objects.requireNonNull(ingest, "ingest");
    }

    /** Creates a stream with no default event-time column and default ingest settings. */
    public static StreamDef of(String name, Schema schema, TickUnit tickUnit) {
        return new StreamDef(name, schema, tickUnit, Optional.empty(), IngestSettings.defaults());
    }

    /**
     * Creates a stream whose columns come from a record, with no default event-time column and
     * default ingest settings. See {@link Schema#of(Class)} for the mapping.
     */
    public static StreamDef of(String name, Class<? extends Record> type, TickUnit tickUnit) {
        return of(name, Schema.of(type), tickUnit);
    }

    /** Returns a copy with a default event-time column. */
    public StreamDef withDefaultTimeColumn(String column) {
        return new StreamDef(name, schema, tickUnit, Optional.of(column), ingest);
    }

    /** Returns a copy with different ingest settings. */
    public StreamDef withIngest(IngestSettings settings) {
        return new StreamDef(name, schema, tickUnit, defaultTimeColumn, settings);
    }
}
