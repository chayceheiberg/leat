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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.time.EventKind;
import org.junit.jupiter.api.Test;

class NullableColumnsTest {

    private static final Schema SCHEMA = Schema.builder()
            .addLong("l", true).addInt("i", true).addDouble("d", true).addBoolean("b", true)
            .addObject("s", String.class, true).addLong("plain").build();

    @Test
    void onlyNullableColumnsHaveNullBits() {
        Batch b = Batch.create(SCHEMA, 4);
        for (int c = 0; c < 5; c++) {
            assertTrue(b.column(c).isNullable());
            assertFalse(b.column(c).isNull(0));
            assertEquals(4, b.column(c).nulls().capacity());
        }
        assertFalse(b.column(5).isNullable());
        assertFalse(b.column(5).isNull(0));
        assertThrows(IllegalStateException.class, () -> b.column(5).nulls());
    }

    private static Batch sample() {
        Batch b = Batch.create(SCHEMA, 4);
        int r0 = b.add(EventKind.INTERVAL, 1, 2);
        b.longColumn(0).values()[r0] = 7;
        b.intColumn(1).values()[r0] = 8;
        b.doubleColumn(2).values()[r0] = 9.5;
        b.booleanColumn(3).values()[r0] = true;
        b.objectColumn(4).values()[r0] = "x";
        int r1 = b.add(EventKind.INTERVAL, 3, 4);
        for (int c = 0; c < 5; c++) {
            b.column(c).nulls().set(r1);
        }
        return b;
    }

    @Test
    void copyKeepsWhichValuesAreNull() {
        Batch copy = sample().copy();
        for (int c = 0; c < 5; c++) {
            assertFalse(copy.column(c).isNull(0), "column " + c + " row 0");
            assertTrue(copy.column(c).isNull(1), "column " + c + " row 1");
        }
        assertEquals(7, copy.longColumn(0).values()[0]);
        assertEquals("x", copy.objectColumn(4).values()[0]);
    }

    @Test
    void copyingAValueOverANullSlotMakesItNonNullAndTheReverse() {
        Batch src = sample();
        Batch dst = Batch.create(SCHEMA, 4);
        dst.add(EventKind.INTERVAL, 0, 0);
        dst.add(EventKind.INTERVAL, 0, 0);
        // dst row 0 starts null, dst row 1 starts non-null.
        for (int c = 0; c < 5; c++) {
            dst.column(c).nulls().set(0);
        }
        src.copyPayloadRow(0, dst, 0); // a value over a null
        src.copyPayloadRow(1, dst, 1); // a null over a (default) value
        for (int c = 0; c < 5; c++) {
            assertFalse(dst.column(c).isNull(0), "column " + c + " row 0");
            assertTrue(dst.column(c).isNull(1), "column " + c + " row 1");
        }
    }

    @Test
    void clearResetsTheNullBits() {
        Batch b = sample();
        b.clear();
        for (int c = 0; c < 5; c++) {
            assertEquals(0, b.column(c).nulls().cardinality(), "column " + c);
        }
    }

    @Test
    void aPooledBatchComesBackWithNoNulls() {
        BatchPool pool = new BatchPool(SCHEMA, 4, 2);
        Batch b = pool.acquire();
        b.add(EventKind.INTERVAL, 1, 2);
        b.column(0).nulls().set(0);
        b.release();
        Batch again = pool.acquire();
        assertEquals(0, again.column(0).nulls().cardinality());
    }
}
