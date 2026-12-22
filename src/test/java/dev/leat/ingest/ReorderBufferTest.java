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

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.time.EventKind;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class ReorderBufferTest {

    private static final Schema SCHEMA = Schema.builder().addLong("ts").addObject("body", String.class).build();

    private static Batch rows(long... times) {
        Batch b = Batch.create(SCHEMA, times.length);
        for (long t : times) {
            int row = b.add(EventKind.INTERVAL, 0, 0);
            b.longColumn(0).values()[row] = t;
            b.objectColumn(1).values()[row] = "body" + t;
        }
        return b;
    }

    @Test
    void poppedRowsDropTheirObjectReferences() {
        ReorderBuffer buffer = new ReorderBuffer(SCHEMA, 4);
        Batch in = rows(2, 1);
        buffer.add(2, in, 0);
        buffer.add(1, in, 1);
        Batch store = buffer.store();

        Batch out = Batch.create(SCHEMA, 2);
        int row = out.add(EventKind.INTERVAL, 1, 2);
        buffer.popInto(out, row);

        assertEquals("body1", out.objectColumn(1).values()[row]);
        long held = Arrays.stream(store.objectColumn(1).values()).filter(o -> o != null).count();
        assertEquals(1, held, "only the row still buffered keeps its reference");
    }

    @Test
    void releasesInTimeOrderAcrossGrowth() {
        ReorderBuffer buffer = new ReorderBuffer(SCHEMA, 2);
        Batch in = rows(5, 4, 3, 2, 1);
        for (int i = 0; i < 5; i++) {
            buffer.add(in.longColumn(0).values()[i], in, i);
        }
        Batch out = Batch.create(SCHEMA, 5);
        for (int i = 0; i < 5; i++) {
            long t = buffer.peekTime();
            int row = out.add(EventKind.INTERVAL, t, t + 1);
            buffer.popInto(out, row);
            assertEquals("body" + t, out.objectColumn(1).values()[row]);
            assertEquals(i + 1, t);
        }
    }
}
