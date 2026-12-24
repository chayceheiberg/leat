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
package dev.leat.ingest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RowWriterGapsTest {

    private static final Schema SCHEMA = Schema.builder().addLong("a").addObject("s", String.class).build();

    @Test
    void columnsOutOfRangeAreRejected() {
        RowWriter w = new RowWriter(batch -> batch.release(), SCHEMA, 4);
        for (int bad : new int[] {-1, 2, 99}) {
            assertThrows(SchemaException.class, () -> w.setLong(bad, 1), "setLong " + bad);
            assertThrows(SchemaException.class, () -> w.setNull(bad), "setNull " + bad);
        }
    }

    @Test
    void flushSendsPartialBatchesOnlyWhenThereIsSomething() {
        List<Integer> sizes = new ArrayList<>();
        RowWriter w = new RowWriter(batch -> {
            sizes.add(batch.count());
            batch.release();
        }, SCHEMA, 8);

        w.flush();
        assertEquals(List.of(), sizes);

        w.setLong(0, 1).setObject(1, "x").append();
        w.setLong(0, 2).setObject(1, "y").append();
        w.flush();
        assertEquals(List.of(2), sizes);

        w.flush();
        assertEquals(List.of(2), sizes);
    }

    @Test
    void aHalfBuiltRowIsDroppedByFlush() {
        List<Integer> sizes = new ArrayList<>();
        RowWriter w = new RowWriter(batch -> {
            sizes.add(batch.count());
            batch.release();
        }, SCHEMA, 8);
        w.setLong(0, 1).setObject(1, "x").append();
        w.setLong(0, 2);
        w.flush();
        w.setLong(0, 3).setObject(1, "z").append();
        w.flush();
        assertEquals(List.of(1, 1), sizes);
    }
}
