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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.Batch;
import dev.leat.batch.BatchPool;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RowTest {

    private static final Schema SCHEMA = Schema.builder()
            .addLong("l").addInt("i").addDouble("d").addBoolean("b").addObject("s", String.class).build();

    private static Batch batch(BatchPool pool, int rows) {
        Batch b = pool == null ? Batch.create(SCHEMA, 8) : pool.acquire();
        for (int r = 0; r < rows; r++) {
            int i = b.add(EventKind.INTERVAL, 100 + r, 200 + r);
            b.longColumn(0).values()[i] = 10L + r;
            b.intColumn(1).values()[i] = 20 + r;
            b.doubleColumn(2).values()[i] = 0.5 + r;
            b.booleanColumn(3).values()[i] = r % 2 == 0;
            b.objectColumn(4).values()[i] = "s" + r;
        }
        return b;
    }

    @Test
    void readsEveryTypeByNameAndPosition() {
        List<String> seen = new ArrayList<>();
        new RowDispatch(row -> {
            assertEquals(5, row.columnCount());
            assertEquals("d", row.columnName(2));
            assertEquals(3, row.columnIndex("b"));
            seen.add(row.eventTime() + " " + row.getLong("l") + " " + row.getInt("i") + " " + row.getDouble("d")
                    + " " + row.getBoolean("b") + " " + row.getString("s") + " " + row.getObject("s")
                    + " " + row.getLong(0) + row.getInt(1) + row.getDouble(2) + row.getBoolean(3) + row.getObject(4));
        }).onBatch(batch(null, 2));
        assertEquals(List.of(
                "100 10 20 0.5 true s0 s0 10200.5trues0",
                "101 11 21 1.5 false s1 s1 11211.5falses1"), seen);
    }

    @Test
    void getterTypesAreStrict() {
        new RowDispatch(row -> {
            assertThrows(SchemaException.class, () -> row.getLong("i"));
            assertThrows(SchemaException.class, () -> row.getInt("l"));
            assertThrows(SchemaException.class, () -> row.getDouble("l"));
            assertThrows(SchemaException.class, () -> row.getBoolean("l"));
            assertThrows(SchemaException.class, () -> row.getObject("l"));
            assertThrows(SchemaException.class, () -> row.getObject("s", Integer.class));
            assertThrows(SchemaException.class, () -> row.getString("l"));
            assertThrows(SchemaException.class, () -> row.getLong("nope"));
            assertThrows(SchemaException.class, () -> row.getLong(9));
            assertEquals("s0", row.getObject("s", CharSequence.class).toString());
        }).onBatch(batch(null, 1));
    }

    @Test
    void aRowIsUnusableOutsideItsCallbackButACopyIsNot() {
        List<Row> kept = new ArrayList<>();
        List<Row> copies = new ArrayList<>();
        new RowDispatch(row -> {
            kept.add(row);
            copies.add(row.copy());
        }).onBatch(batch(null, 2));
        assertThrows(IllegalStateException.class, () -> kept.get(0).getLong("l"));
        assertThrows(IllegalStateException.class, () -> kept.get(1).eventTime());
        assertEquals(10, copies.get(0).getLong("l"));
        assertEquals("s1", copies.get(1).getString("s"));
        assertEquals(101, copies.get(1).eventTime());
        assertEquals(0.5, copies.get(0).getDouble("d"));
        assertTrue(copies.get(0).getBoolean("b"));
        assertFalse(copies.get(1).getBoolean("b"));
        assertEquals("Row(detached)", kept.get(0).toString());
        assertEquals("Row(l=10, i=20, d=0.5, b=true, s=s0)", copies.get(0).toString());
    }

    @Test
    void aCopyDoesNotChangeWhenTheBatchIsReused() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 2);
        List<Row> copies = new ArrayList<>();
        new RowDispatch(row -> copies.add(row.copy())).onBatch(batch(pool, 1));
        Batch again = pool.acquire();
        int i = again.add(EventKind.INTERVAL, 5, 5);
        again.longColumn(0).values()[i] = 999;
        assertEquals(10, copies.get(0).getLong("l"));
    }

    @Test
    void skipsFilteredRowsAndSendsWatermarksToTheirOwnMethod() {
        Batch b = batch(null, 3);
        b.filtered().set(1);
        b.add(EventKind.WATERMARK, 77, 0);
        List<String> events = new ArrayList<>();
        new RowDispatch(new RowHandler() {
            @Override
            public void onRow(Row row) {
                events.add("row " + row.getLong("l"));
            }

            @Override
            public void onWatermark(long time) {
                events.add("watermark " + time);
            }
        }).onBatch(b);
        assertEquals(List.of("row 10", "row 12", "watermark 77"), events);
    }

    @Test
    void watermarksAreIgnoredByDefault() {
        Batch b = batch(null, 1);
        b.add(EventKind.WATERMARK, 77, 0);
        List<Long> rows = new ArrayList<>();
        new RowDispatch(row -> rows.add(row.getLong("l"))).onBatch(b);
        assertEquals(List.of(10L), rows);
    }

    @Test
    void theBatchIsReleasedAfterwardsEvenWhenTheHandlerThrows() {
        BatchPool pool = new BatchPool(SCHEMA, 8, 2);
        new RowDispatch(row -> {}).onBatch(batch(pool, 2));
        assertEquals(1, pool.idle());
        RowDispatch throwing = new RowDispatch(row -> {
            throw new IllegalArgumentException("boom");
        });
        assertThrows(IllegalArgumentException.class, () -> throwing.onBatch(batch(pool, 2)));
        assertEquals(1, pool.idle());
        assertEquals(1, pool.allocated());
    }

    @Test
    void aRowIsDetachedEvenWhenTheHandlerThrows() {
        List<Row> kept = new ArrayList<>();
        RowDispatch throwing = new RowDispatch(row -> {
            kept.add(row);
            throw new IllegalArgumentException("boom");
        });
        assertThrows(IllegalArgumentException.class, () -> throwing.onBatch(batch(null, 1)));
        assertThrows(IllegalStateException.class, () -> kept.get(0).getLong("l"));
    }

    @Test
    void aNullHandlerIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new RowDispatch(null));
    }

    private static final Schema NULLABLE = Schema.builder()
            .addLong("l", true).addInt("i", true).addDouble("d", true).addBoolean("b", true)
            .addObject("s", String.class, true).addLong("plain").build();

    private static Batch nullableBatch() {
        Batch b = Batch.create(NULLABLE, 4);
        int r0 = b.add(EventKind.INTERVAL, 1, 2);
        b.longColumn(0).values()[r0] = 5;
        b.intColumn(1).values()[r0] = 6;
        b.doubleColumn(2).values()[r0] = 7.5;
        b.booleanColumn(3).values()[r0] = true;
        b.objectColumn(4).values()[r0] = "v";
        b.longColumn(5).values()[r0] = 1;
        int r1 = b.add(EventKind.INTERVAL, 3, 4);
        for (int c = 0; c < 5; c++) {
            b.column(c).nulls().set(r1);
        }
        b.longColumn(5).values()[r1] = 2;
        return b;
    }

    @Test
    void isNullTellsNullFromValueByNameAndPosition() {
        List<String> seen = new ArrayList<>();
        new RowDispatch(row -> {
            StringBuilder sb = new StringBuilder();
            for (int c = 0; c < row.columnCount(); c++) {
                sb.append(row.isNull(c) ? 'N' : 'v');
            }
            seen.add(sb + " " + row.isNull("l") + " " + row.isNull("plain"));
        }).onBatch(nullableBatch());
        assertEquals(List.of("vvvvvv false false", "NNNNNv true false"), seen);
    }

    @Test
    void gettersOnANullThrowAndObjectGettersReturnNull() {
        new RowDispatch(row -> {
            if (row.getLong("plain") == 1) {
                assertEquals(5, row.getLong("l"));
                assertEquals("v", row.getString("s"));
                return;
            }
            NullPointerException e = assertThrows(NullPointerException.class, () -> row.getLong("l"));
            assertTrue(e.getMessage().contains("'l'") && e.getMessage().contains("isNull"), e.getMessage());
            assertThrows(NullPointerException.class, () -> row.getInt("i"));
            assertThrows(NullPointerException.class, () -> row.getDouble("d"));
            assertThrows(NullPointerException.class, () -> row.getBoolean("b"));
            assertThrows(NullPointerException.class, () -> row.getLong(0));
            assertEquals(null, row.getString("s"));
            assertEquals(null, row.getObject("s"));
            assertEquals(null, row.getObject(4));
        }).onBatch(nullableBatch());
    }

    @Test
    void aCopyKeepsNullsAndToStringShowsThem() {
        List<Row> kept = new ArrayList<>();
        List<String> text = new ArrayList<>();
        new RowDispatch(row -> {
            kept.add(row.copy());
            text.add(row.toString());
        }).onBatch(nullableBatch());
        assertEquals(false, kept.get(0).isNull("l"));
        assertEquals(5, kept.get(0).getLong("l"));
        assertEquals(true, kept.get(1).isNull("l"));
        assertEquals(true, kept.get(1).isNull("s"));
        assertEquals("Row(l=5, i=6, d=7.5, b=true, s=v, plain=1)", text.get(0));
        assertEquals("Row(l=null, i=null, d=null, b=null, s=null, plain=2)", text.get(1));
    }

    @Test
    void isNullChecksTheColumnAndTheRowIsStillLive() {
        List<Row> kept = new ArrayList<>();
        new RowDispatch(row -> {
            assertThrows(SchemaException.class, () -> row.isNull(-1));
            assertThrows(SchemaException.class, () -> row.isNull(99));
            assertThrows(SchemaException.class, () -> row.isNull("nope"));
            kept.add(row);
        }).onBatch(nullableBatch());
        assertThrows(IllegalStateException.class, () -> kept.get(0).isNull("l"));
    }
}
