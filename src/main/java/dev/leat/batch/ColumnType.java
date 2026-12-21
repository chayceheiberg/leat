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
package dev.leat.batch;

/** The storage type of a payload column. */
public enum ColumnType {
    /** 64-bit integers, stored in a {@code long[]}. */
    LONG,
    /** 32-bit integers, stored in an {@code int[]}. */
    INT,
    /** 64-bit floating point, stored in a {@code double[]}. */
    DOUBLE,
    /** Booleans, stored in a {@code boolean[]}. */
    BOOLEAN,
    /** Any reference type, stored in an {@code Object[]}. Slower than the primitive types. */
    OBJECT
}
