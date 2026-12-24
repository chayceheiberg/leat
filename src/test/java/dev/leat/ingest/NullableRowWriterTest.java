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

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class NullableRowWriterTest {

    private static final Schema SCHEMA = Schema.builder()
            .addLong("ts").addDouble("price", true).addObject("venue", String.class, true)
            .addObject("name", String.class, false).addInt("qty").build();

    /** Writes rows into a recycling pool and returns each data row as text, with NULL for nulls. */
    private static List<String> collect(Ingest in, List<String> out) {
        in.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) == EventKind.WATERMARK) {
                    continue;
                }
                out.add(batch.longColumn(0).values()[r]
                        + "/" + (batch.column(1).isNull(r) ? "NULL" : batch.doubleColumn(1).values()[r])
                        + "/" + (batch.column(2).isNull(r) ? "NULL" : batch.objectColumn(2).values()[r])
                        + "/" + batch.objectColumn(3).values()[r]
                        + "/" + batch.intColumn(4).values()[r]);
            }
            batch.release();
        });
        return out;
    }

    @Test
    void unsetNullableColumnsAreNullAndOthersTakeTheirDefaults() {
        Ingest in = new Ingest(SCHEMA, "ts", IngestSettings.defaults());
        List<String> got = collect(in, new ArrayList<>());
        in.rows().setLong("ts", 1).append();
        in.close();
        assertEquals(List.of("1/NULL/NULL//0"), got);
    }

    @Test
    void aSetterMakesAColumnNonNullAndSetNullMakesItNullAgain() {
        Ingest in = new Ingest(SCHEMA, "ts", IngestSettings.defaults());
        List<String> got = collect(in, new ArrayList<>());
        RowWriter rows = in.rows();
        rows.setLong("ts", 1).setDouble("price", 2.5).setObject("venue", "NYSE").append();
        rows.setLong("ts", 2).setDouble("price", 2.5).setNull("price").setObject("venue", "A").setNull("venue")
                .append();
        rows.setLong("ts", 3).setNull("price").setDouble("price", 4.5).append();
        in.close();
        assertEquals(List.of("1/2.5/NYSE//0", "2/NULL/NULL//0", "3/4.5/NULL//0"), got);
    }

    @Test
    void nullsCannotBeWrittenToColumnsThatAreNotNullable() {
        Ingest in = new Ingest(SCHEMA, "ts", IngestSettings.defaults());
        RowWriter rows = in.rows();
        SchemaException e = assertThrows(SchemaException.class, () -> rows.setNull("qty"));
        assertEquals(true, e.getMessage().contains("'qty'") && e.getMessage().contains("not nullable"));
        assertThrows(SchemaException.class, () -> rows.setObject("name", null));
        assertThrows(SchemaException.class, () -> rows.setNull(99));
        assertThrows(SchemaException.class, () -> rows.setNull("nope"));
    }

    @Test
    void aRecycledBatchDoesNotLeakEarlierNullsOrValuesIntoLaterRows() {
        // Capacity 2: rows 1 and 2 fill a batch, and rows 3 and 4 reuse it.
        Ingest in = new Ingest(SCHEMA, "ts", IngestSettings.defaults().withBatchSize(2));
        List<String> got = collect(in, new ArrayList<>());
        RowWriter rows = in.rows();
        rows.setLong("ts", 1).setDouble("price", 1.5).setObject("venue", "A").append();
        rows.setLong("ts", 2).setNull("price").setNull("venue").append();
        rows.setLong("ts", 3).append(); // all defaults: nullable columns are null again
        rows.setLong("ts", 4).setDouble("price", 9.5).append();
        in.close();
        assertEquals(List.of("1/1.5/A//0", "2/NULL/NULL//0", "3/NULL/NULL//0", "4/9.5/NULL//0"), got);
    }

    @Test
    void nullsStayWithTheirRowsWhenTheIngestReordersThem() {
        Ingest in = new Ingest(SCHEMA, "ts", IngestSettings.defaults().withSlack(10));
        List<String> got = collect(in, new ArrayList<>());
        RowWriter rows = in.rows();
        rows.setLong("ts", 5).setDouble("price", 5.5).setObject("venue", "five").append();
        rows.setLong("ts", 3).setNull("price").setObject("venue", "three").append();
        rows.setLong("ts", 4).setDouble("price", 4.5).setNull("venue").append();
        in.close();
        assertEquals(List.of("3/NULL/three//0", "4/4.5/NULL//0", "5/5.5/five//0"), got);
    }

    @Test
    void theTimeColumnCannotBeNullable() {
        Schema nullableTime = Schema.builder().addLong("ts", true).addInt("qty").build();
        SchemaException e = assertThrows(SchemaException.class,
                () -> new Ingest(nullableTime, "ts", IngestSettings.defaults()));
        assertEquals(true, e.getMessage().contains("must not be nullable"), e.getMessage());
    }
}
