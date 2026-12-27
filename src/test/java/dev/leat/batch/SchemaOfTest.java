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

    record Boxed(Long ts, Integer n, Double d, Boolean b) {}

    record Marked(long ts, @NonNull String symbol, String venue, @NonNull Long count, Long other, List<String> tags) {}

    record MarkedOther(@NonNull List<String> tags) {}

    record NonNullBoxed(@NonNull Long a, @NonNull Integer b, @NonNull Double c, @NonNull Boolean d) {}

    record BoxedSmall(Short s) {}

    record BoxedFloat(Float f) {}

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
        assertEquals("g", s.name(6));
        assertEquals("h.ts", s.name(7), "a record component is flattened, not kept as one column");
        assertEquals(11, s.size());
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
    void rejectsTypesWithoutAColumnType() {
        for (Class<? extends Record> type :
                List.of(Small.class, Floaty.class, Chars.class, Bytes.class, BoxedSmall.class, BoxedFloat.class)) {
            SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(type));
            assertEquals(true, e.getMessage().contains("no column type"), e.getMessage());
        }
    }

    @Test
    void boxedNumbersAndBooleansAreNullableColumnsOfTheSameType() {
        Schema s = Schema.of(Boxed.class);
        assertEquals(ColumnType.LONG, s.type(0));
        assertEquals(ColumnType.INT, s.type(1));
        assertEquals(ColumnType.DOUBLE, s.type(2));
        assertEquals(ColumnType.BOOLEAN, s.type(3));
        for (int i = 0; i < 4; i++) {
            assertEquals(true, s.isNullable(i), s.name(i));
        }
        assertEquals(Schema.builder().addLong("ts", true).addInt("n", true).addDouble("d", true)
                .addBoolean("b", true).build(), s);
    }

    @Test
    void primitivesAreNotNullableButStringsAre() {
        Schema s = Schema.of(Trade.class);
        assertEquals(false, s.isNullable(0), "long");
        assertEquals(true, s.isNullable(1), "String");
        assertEquals(false, s.isNullable(2), "double");
        assertEquals(false, s.isNullable(3), "int");
    }

    @Test
    void theNonNullAnnotationTurnsOffNullabilityForStringsAndBoxedTypes() {
        Schema s = Schema.of(Marked.class);
        assertEquals(false, s.isNullable(0), "long");
        assertEquals(false, s.isNullable(1), "@NonNull String");
        assertEquals(true, s.isNullable(2), "plain String");
        assertEquals(false, s.isNullable(3), "@NonNull Long");
        assertEquals(ColumnType.LONG, s.type(3));
        assertEquals(true, s.isNullable(4), "plain Long");
        assertEquals(true, s.isNullable(5), "a list has no default, so it is always nullable");
    }

    @Test
    void nullabilityIsPartOfSchemaEquality() {
        Schema plain = Schema.builder().addLong("a").build();
        Schema nullable = Schema.builder().addLong("a", true).build();
        assertEquals(false, plain.equals(nullable));
        assertEquals(false, plain.hashCode() == nullable.hashCode());
        assertEquals("Schema(a LONG?)", nullable.toString());
        assertEquals("Schema(a LONG)", plain.toString());
    }

    @Test
    void everyBoxedTypeCanBeMarkedNonNull() {
        Schema s = Schema.of(NonNullBoxed.class);
        assertEquals(Schema.builder().addLong("a").addInt("b").addDouble("c").addBoolean("d").build(), s);
    }

    @Test
    void aClassWithNoDefaultValueCannotBeMarkedNonNull() {
        SchemaException e = assertThrows(SchemaException.class, () -> Schema.of(MarkedOther.class));
        assertEquals(true, e.getMessage().contains("'tags'") && e.getMessage().contains("@NonNull"), e.getMessage());
    }
}
