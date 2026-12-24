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

import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;

/** The types of the query language (spec 5.1). */
public enum SqlType {
    BOOLEAN,
    INT,
    LONG,
    DOUBLE,
    STRING,
    /** An instant in ticks, stored as a long. */
    TIMESTAMP,
    /** A duration in ticks, stored as a long. */
    INTERVAL,
    /** An object column of some other Java type. It can be selected but not used in expressions. */
    OBJECT,
    /**
     * The type of a bare {@code NULL} before it is matched with the expression around it. It never
     * appears in a result.
     */
    NULL;

    /** Returns whether values of this type are numbers that widen to each other. */
    public boolean isNumeric() {
        return this == INT || this == LONG || this == DOUBLE;
    }

    /** Returns whether values are held as a long: an int, long, timestamp or interval. */
    boolean isIntegral() {
        return this == INT || this == LONG || this == TIMESTAMP || this == INTERVAL;
    }

    /** Returns how a column of this type is stored in a batch. */
    public ColumnType storage() {
        return switch (this) {
            case BOOLEAN -> ColumnType.BOOLEAN;
            case INT -> ColumnType.INT;
            case LONG, TIMESTAMP, INTERVAL -> ColumnType.LONG;
            case DOUBLE -> ColumnType.DOUBLE;
            case STRING, OBJECT -> ColumnType.OBJECT;
            case NULL -> throw new IllegalStateException("NULL has no storage type");
        };
    }

    /** Returns the query type of column {@code column} of {@code schema}. */
    static SqlType ofColumn(Schema schema, int column) {
        return switch (schema.type(column)) {
            case BOOLEAN -> BOOLEAN;
            case INT -> INT;
            case LONG -> LONG;
            case DOUBLE -> DOUBLE;
            case OBJECT -> schema.javaType(column) == String.class ? STRING : OBJECT;
        };
    }

    /** Returns the wider of two numeric types. */
    static SqlType widen(SqlType a, SqlType b) {
        if (a == DOUBLE || b == DOUBLE) {
            return DOUBLE;
        }
        return a == LONG || b == LONG ? LONG : INT;
    }
}
