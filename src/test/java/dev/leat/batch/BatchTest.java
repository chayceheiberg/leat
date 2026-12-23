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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import org.junit.jupiter.api.Test;

class BatchTest {

    private static Schema schema() {
        return Schema.builder().addDouble("price").addLong("id").addObject("symbol", String.class).build();
    }

    @Test
    void createsOneColumnPerSchemaFieldWithMatchingType() {
        Batch b = Batch.create(schema(), 8);
        assertEquals(ColumnType.DOUBLE, b.column(0).type());
        assertEquals(ColumnType.LONG, b.column(1).type());
        assertEquals(ColumnType.OBJECT, b.column(2).type());
        assertEquals(8, b.doubleColumn(0).capacity());
        assertEquals(8, b.syncTimes().length);
    }

    @Test
    void addAppendsTimeFieldsAndPayloadCanBeFilled() {
        Batch b = Batch.create(schema(), 4);
        int row = b.add(EventKind.INTERVAL, 10, 20);
        b.doubleColumn(0).values()[row] = 5.5;
        b.objectColumn(2).values()[row] = "ABC";
        assertEquals(0, row);
        assertEquals(1, b.count());
        assertEquals(10, b.syncTimes()[0]);
        assertEquals(20, b.otherTimes()[0]);
        assertEquals(EventKind.INTERVAL, b.kind(0));
        assertEquals(5.5, b.doubleColumn(0).values()[0]);
    }

    @Test
    void addFailsWhenFull() {
        Batch b = Batch.create(schema(), 1);
        b.add(EventKind.START, 1, Validity.FOREVER);
        assertTrue(b.isFull());
        assertThrows(IllegalStateException.class, () -> b.add(EventKind.START, 2, Validity.FOREVER));
    }

    @Test
    void validityFollowsEachKindsConvention() {
        Batch b = Batch.create(schema(), 4);
        b.add(EventKind.INTERVAL, 10, 20);
        b.add(EventKind.START, 10, Validity.FOREVER);
        b.add(EventKind.END, 20, 10);
        b.add(EventKind.WATERMARK, 30, 0);
        assertEquals(new Validity(10, 20), b.validity(0));
        assertEquals(Validity.openEnded(10), b.validity(1));
        assertEquals(new Validity(10, 20), b.validity(2));
        assertThrows(IllegalStateException.class, () -> b.validity(3));
    }

    @Test
    void filteredRowsAreNotLive() {
        Batch b = Batch.create(schema(), 4);
        b.add(EventKind.INTERVAL, 1, 2);
        b.add(EventKind.INTERVAL, 2, 3);
        b.filtered().set(1);
        assertTrue(b.isLive(0));
        assertFalse(b.isLive(1));
        assertFalse(b.isLive(2)); // beyond count
    }

    @Test
    void clearResetsRowsBitsAndObjectReferences() {
        Batch b = Batch.create(schema(), 4);
        int row = b.add(EventKind.INTERVAL, 1, 2);
        b.objectColumn(2).values()[row] = "ABC";
        b.filtered().set(row);
        b.clear();
        assertEquals(0, b.count());
        assertEquals(0, b.filtered().cardinality());
        assertNull(b.objectColumn(2).values()[0]);
    }

    @Test
    void copyTimesAndFilterFromCopiesRowsButNotPayload() {
        Batch source = Batch.create(schema(), 4);
        int row = source.add(EventKind.INTERVAL, 7, 9);
        source.doubleColumn(0).values()[row] = 1.5;
        source.filtered().set(row);
        Batch target = Batch.create(Schema.builder().addInt("other").build(), 4);

        target.copyTimesAndFilterFrom(source);

        assertEquals(1, target.count());
        assertEquals(7, target.syncTimes()[0]);
        assertEquals(9, target.otherTimes()[0]);
        assertEquals(EventKind.INTERVAL, target.kind(0));
        assertFalse(target.isLive(0));
        assertThrows(IllegalArgumentException.class,
                () -> target.copyTimesAndFilterFrom(Batch.create(schema(), 8)));
    }

    @Test
    void copyPayloadRowMovesValuesAndRejectsADifferentSchema() {
        Batch src = Batch.create(schema(), 4);
        Batch dst = Batch.create(schema(), 4);
        int row = src.add(EventKind.INTERVAL, 1, 2);
        src.longColumn(1).values()[row] = 42;
        src.copyPayloadRow(row, dst, 3);
        assertEquals(42, dst.longColumn(1).values()[3]);
        Batch other = Batch.create(Schema.builder().addLong("x").build(), 4);
        assertThrows(SchemaException.class, () -> src.copyPayloadRow(row, other, 0));
    }

    @Test
    void copyIsIndependentOfTheOriginal() {
        Schema schema = Schema.builder().addLong("a").addObject("o", String.class).build();
        Batch b = Batch.create(schema, 4);
        int r0 = b.add(EventKind.INTERVAL, 5, 6);
        b.longColumn(0).values()[r0] = 42;
        b.objectColumn(1).values()[r0] = "x";
        int r1 = b.add(EventKind.WATERMARK, 9, 0);
        b.filtered().set(r1);
        Batch c = b.copy();
        assertEquals(2, c.count());
        assertEquals(5, c.syncTimes()[0]);
        assertEquals(6, c.otherTimes()[0]);
        assertEquals(EventKind.WATERMARK, c.kind(1));
        assertEquals(42, c.longColumn(0).values()[0]);
        assertEquals("x", c.objectColumn(1).values()[0]);
        assertEquals(true, c.filtered().get(1));
        b.longColumn(0).values()[0] = 1;
        b.clear();
        assertEquals(42, c.longColumn(0).values()[0]);
        assertEquals(2, c.count());
    }

    @Test
    void rejectsANullSchema() {
        assertThrows(IllegalArgumentException.class, () -> Batch.create(null, 4));
        assertThrows(IllegalArgumentException.class, () -> new BatchPool(null, 4, 1));
    }

    @Test
    void rejectsNonPositiveCapacity() {
        assertThrows(IllegalArgumentException.class, () -> Batch.create(schema(), 0));
    }
}
