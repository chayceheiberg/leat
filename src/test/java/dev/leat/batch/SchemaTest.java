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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class SchemaTest {

    private static Schema trades() {
        return Schema.builder().addDouble("price").addInt("qty").addObject("symbol", String.class).build();
    }

    @Test
    void keepsFieldOrderAndTypes() {
        Schema s = trades();
        assertEquals(3, s.size());
        assertEquals("price", s.name(0));
        assertEquals(ColumnType.INT, s.type(1));
        assertEquals(ColumnType.OBJECT, s.type(2));
        assertEquals(double.class, s.javaType(0));
        assertEquals(String.class, s.javaType(2));
    }

    @Test
    void indexOfFindsFieldsAndRejectsUnknown() {
        Schema s = trades();
        assertEquals(1, s.indexOf("qty"));
        assertThrows(IllegalArgumentException.class, () -> s.indexOf("nope"));
    }

    @Test
    void rejectsDuplicateAndBlankNames() {
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addInt("a").addLong("a"));
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addInt(" "));
    }

    @Test
    void rejectsPrimitiveClassForObjectField() {
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addObject("x", int.class));
    }

    @Test
    void equalityIsStructural() {
        assertEquals(trades(), trades());
        assertEquals(trades().hashCode(), trades().hashCode());
        assertNotEquals(trades(), Schema.builder().addDouble("price").build());
    }
}
