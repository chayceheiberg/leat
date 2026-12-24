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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class ColumnGapsTest {

    @Test
    void everyColumnClassReportsItsTypeAndCapacity() {
        List<Column> columns = List.of(new LongColumn(5), new IntColumn(5), new DoubleColumn(5),
                new BooleanColumn(5), new ObjectColumn(5));
        List<ColumnType> types = List.of(ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE, ColumnType.BOOLEAN,
                ColumnType.OBJECT);
        for (int i = 0; i < columns.size(); i++) {
            Column c = columns.get(i);
            assertEquals(types.get(i), c.type());
            assertEquals(5, c.capacity());
            assertFalse(c.isNullable());
            assertThrows(IllegalStateException.class, c::nulls, c.getClass().getSimpleName());
            assertFalse(c.isNull(0));
        }
    }

    @Test
    void nullableColumnsKeepOneBitPerRow() {
        List<Column> columns = List.of(new LongColumn(5, true), new IntColumn(5, true), new DoubleColumn(5, true),
                new BooleanColumn(5, true), new ObjectColumn(5, true));
        for (Column c : columns) {
            assertTrue(c.isNullable());
            c.nulls().set(3);
            assertTrue(c.isNull(3), c.getClass().getSimpleName());
            assertFalse(c.isNull(2));
        }
    }

    @Test
    void bitVectorRejectsNegativeCapacityAndFindsNothingPastTheEnd() {
        assertThrows(IllegalArgumentException.class, () -> new BitVector(-1));
        BitVector bits = new BitVector(64);
        for (int i = 0; i < 64; i++) {
            bits.set(i);
        }
        assertEquals(-1, bits.nextClear(0));
        assertEquals(-1, bits.nextClear(40));
    }

    @Test
    void schemasCompareByEveryPart() {
        Schema base = Schema.builder().addLong("a").addObject("s", String.class).build();
        assertEquals(base, Schema.builder().addLong("a").addObject("s", String.class).build());
        assertNotEquals(base, Schema.builder().addLong("a").addObject("s", String.class, false).build());
        assertNotEquals(base, Schema.builder().addLong("a").addObject("s", Object.class).build());
        assertNotEquals(base, Schema.builder().addInt("a").addObject("s", String.class).build());
        assertNotEquals(base, Schema.builder().addLong("a").build());
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addLong(" "));
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addLong(null));
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addLong("a").addInt("a"));
        assertThrows(IllegalArgumentException.class, () -> Schema.builder().addObject("p", int.class, true));
        assertTrue(Schema.builder().addObject("o", Object.class, false).build().isNullable(0));
    }
}
