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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class SchemaOfTest {

    record Trade(long ts, String symbol, double price, int qty) {}

    record Everything(long a, int b, double c, boolean d, String e, List<String> f, int[] g, Trade h) {}

    record Empty() {}

    record Boxed(Long ts) {}

    record Small(short s) {}

    record Floaty(float f) {}

    record Chars(char c) {}

    record Bytes(byte b) {}

    record Generic<T>(long ts, T value) {}

    @Test
    void mapsComponentsInOrderWithTheirNamesAndTypes() {
        Schema expected = Schema.builder()
                .addLong("ts").addObject("symbol", String.class).addDouble("price").addInt("qty").build();
        assertEquals(expected, Schema.of(Trade.class));
    }

    @Test
    void mapsEveryPrimitiveAndKeepsTheDeclaredClassOfObjects() {
        Schema s = Schema.of(Everything.class);
        assertEquals(ColumnType.LONG, s.type(0));
        assertEquals(ColumnType.INT, s.type(1));
        assertEquals(ColumnType.DOUBLE, s.type(2));
        assertEquals(ColumnType.BOOLEAN, s.type(3));
        assertEquals(ColumnType.OBJECT, s.type(4));
        assertEquals(String.class, s.javaType(4));
        assertEquals(List.class, s.javaType(5));
        assertEquals(int[].class, s.javaType(6));
        assertEquals(Trade.class, s.javaType(7));
        assertEquals("g", s.name(6));
    }

    @Test
    void genericComponentsUseTheirErasure() {
        assertEquals(Object.class, Schema.of(Generic.class).javaType(1));
    }

    @Test
    void rejectsWhatIsNotARecord() {
        assertThrows(IllegalArgumentException.class, () -> Schema.of(null));
        @SuppressWarnings({"unchecked", "rawtypes"})
        Class<? extends Record> notARecord = (Class) String.class;
        assertThrows(IllegalArgumentException.class, () -> Schema.of(notARecord));
    }

    @Test
    void rejectsRecordsWithoutColumns() {
        SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(Empty.class));
        assertEquals(true, e.getMessage().contains("no components"));
    }

    @Test
    void rejectsBoxedTypesAndPrimitivesWithoutAColumnType() {
        SchemaException boxed = assertThrows(SchemaException.class, () -> Schema.of(Boxed.class));
        assertEquals(true, boxed.getMessage().contains("'ts'") && boxed.getMessage().contains("boxed"));
        for (Class<? extends Record> type : List.of(Small.class, Floaty.class, Chars.class, Bytes.class)) {
            SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(type));
            assertEquals(true, e.getMessage().contains("no column type"), e.getMessage());
        }
    }
}
