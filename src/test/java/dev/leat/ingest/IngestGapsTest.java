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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.operator.Receiver;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class IngestGapsTest {

    @Test
    void settingsRejectNonsense() {
        assertThrows(IllegalArgumentException.class, () -> new IngestSettings(-1, LatePolicy.DROP, 10));
        assertThrows(IllegalArgumentException.class, () -> new IngestSettings(0, null, 10));
        assertThrows(IllegalArgumentException.class, () -> new IngestSettings(0, LatePolicy.DROP, 0));
        assertThrows(IllegalArgumentException.class, () -> new IngestSettings(0, LatePolicy.DROP, -4));
        IngestSettings d = IngestSettings.defaults();
        assertEquals(5, d.withSlack(5).slack());
        assertEquals(LatePolicy.FAIL, d.withLatePolicy(LatePolicy.FAIL).latePolicy());
        assertEquals(7, d.withBatchSize(7).batchSize());
        assertThrows(IllegalArgumentException.class, () -> d.withBatchSize(0));
    }

    record Boxed(long ts, Long big, Integer small, Double ratio, Boolean flag) {}

    @Test
    void recordWriterHandlesPresentAndMissingBoxedValues() {
        Schema schema = Schema.of(Boxed.class);
        List<String> seen = new ArrayList<>();
        Receiver out = batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.isLive(r) && batch.kind(r) != dev.leat.time.EventKind.WATERMARK) {
                    StringBuilder sb = new StringBuilder();
                    for (int c = 1; c < schema.size(); c++) {
                        sb.append(batch.column(c).isNull(r) ? "null" : switch (schema.type(c)) {
                            case LONG -> String.valueOf(batch.longColumn(c).values()[r]);
                            case INT -> String.valueOf(batch.intColumn(c).values()[r]);
                            case DOUBLE -> String.valueOf(batch.doubleColumn(c).values()[r]);
                            case BOOLEAN -> String.valueOf(batch.booleanColumn(c).values()[r]);
                            case OBJECT -> "?";
                        }).append(';');
                    }
                    seen.add(sb.toString());
                }
            }
            batch.release();
        };
        Ingest ingest = new Ingest(schema, "ts", IngestSettings.defaults());
        ingest.connect(out);
        RecordWriter<Boxed> w = RecordWriter.of(ingest.rows(), Boxed.class);
        w.append(new Boxed(1, 5L, 6, 7.5, true));
        w.append(new Boxed(2, null, null, null, null));
        ingest.close();
        assertEquals(List.of("5;6;7.5;true;", "null;null;null;null;"), seen);
    }

    /** A record whose accessor throws a checked exception without declaring it. */
    record Sneaky(long ts) {
        @Override
        public long ts() {
            return Sneaky.<RuntimeException>sneak(new java.io.IOException("disk gone"));
        }

        @SuppressWarnings("unchecked")
        private static <E extends Throwable> long sneak(Throwable t) throws E {
            throw (E) t;
        }
    }

    @Test
    void aCheckedExceptionFromAnAccessorIsWrapped() {
        Ingest ingest = new Ingest(Schema.of(Sneaky.class), "ts", IngestSettings.defaults());
        ingest.connect(Batch::release);
        RecordWriter<Sneaky> w = RecordWriter.of(ingest.rows(), Sneaky.class);
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> w.append(new Sneaky(1)));
        assertInstanceOf(java.io.IOException.class, e.getCause());
    }
}
