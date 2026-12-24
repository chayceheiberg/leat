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
package dev.leat.internal.operator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.time.EventKind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Operator paths the engine-level tests do not reach: other column types, builder arguments, empty output. */
class OperatorGapsTest {

    private static final Schema WIDE = Schema.builder()
            .addLong("l").addDouble("d").addBoolean("b").addInt("i").build();

    private static Batch wideRow(long time, long l, double d, boolean b, int i) {
        Batch batch = Batch.create(WIDE, 4);
        int row = batch.add(EventKind.INTERVAL, time, time + 1);
        batch.longColumn(0).values()[row] = l;
        batch.doubleColumn(1).values()[row] = d;
        batch.booleanColumn(2).values()[row] = b;
        batch.intColumn(3).values()[row] = i;
        return batch;
    }

    private static Batch watermark(Schema schema, long time) {
        Batch batch = Batch.create(schema, 4);
        batch.add(EventKind.WATERMARK, time, 0);
        return batch;
    }

    @Test
    void unionCopiesEveryColumnType() {
        Union union = Union.of(WIDE);
        List<String> seen = new ArrayList<>();
        union.connect(batch -> {
            for (int r = 0; r < batch.count(); r++) {
                if (batch.kind(r) != EventKind.WATERMARK) {
                    seen.add(batch.longColumn(0).values()[r] + "/" + batch.doubleColumn(1).values()[r] + "/"
                            + batch.booleanColumn(2).values()[r] + "/" + batch.intColumn(3).values()[r]);
                }
            }
            batch.release();
        });
        assertEquals(WIDE, union.schema());

        union.left().onBatch(wideRow(1, 10, 1.5, true, 3));
        union.right().onBatch(wideRow(2, 20, 2.5, false, 4));
        union.left().onBatch(watermark(WIDE, Long.MAX_VALUE));
        union.right().onBatch(watermark(WIDE, Long.MAX_VALUE));

        assertEquals(List.of("10/1.5/true/3", "20/2.5/false/4"), seen);
    }

    @Test
    void unionWithNothingToEmitSendsNoEmptyBatchOfData() {
        Union union = Union.of(WIDE);
        List<Integer> sizes = new ArrayList<>();
        union.connect(batch -> {
            sizes.add(batch.count());
            batch.release();
        });
        union.left().onBatch(watermark(WIDE, 5));
        union.right().onBatch(watermark(WIDE, 5));
        assertTrue(sizes.stream().allMatch(n -> n > 0), sizes.toString());
    }

    @Test
    void selectComputesANullableLongColumn() {
        Select select = Select.from(WIDE)
                .longExpr("twice", (b, r) -> b.longColumn(0).values()[r] * 2, (b, r) -> b.intColumn(3).values()[r] < 0)
                .build();
        List<String> seen = new ArrayList<>();
        select.connect(batch -> {
            assertTrue(batch.column(0).isNullable());
            for (int r = 0; r < batch.count(); r++) {
                seen.add(batch.column(0).isNull(r) ? "null" : String.valueOf(batch.longColumn(0).values()[r]));
            }
            batch.release();
        });
        Batch in = Batch.create(WIDE, 4);
        for (int[] v : new int[][] {{4, 1}, {5, -1}, {6, 0}}) {
            int row = in.add(EventKind.INTERVAL, 1, 2);
            in.longColumn(0).values()[row] = v[0];
            in.intColumn(3).values()[row] = v[1];
        }
        select.onBatch(in);
        assertEquals(List.of("8", "null", "12"), seen);
    }

    @Test
    void joinBuilderChecksItsArguments() {
        Schema keyed = Schema.builder().addLong("k").addDouble("v").build();
        assertThrows(IllegalArgumentException.class, () -> TemporalJoin.builder(null, keyed));
        assertThrows(IllegalArgumentException.class, () -> TemporalJoin.builder(keyed, null));
        TemporalJoin.Builder builder = TemporalJoin.builder(keyed, keyed);
        assertThrows(IllegalArgumentException.class, () -> builder.within(0));
        assertThrows(IllegalArgumentException.class, () -> builder.within(-5));
        assertThrows(dev.leat.batch.SchemaException.class, () -> builder.on("k", "v"));
        TemporalJoin join = builder.on("k", "k").within(3).leftPrefix(null).rightPrefix("r_").build();
        assertEquals("k", join.schema().name(0));
        assertEquals("r_k", join.schema().name(2));
        assertFalse(join.schema().name(1).startsWith("r_"));
    }

    @Test
    void aggregateBuildersRejectNonPositiveBatchSizes() {
        Schema in = Schema.builder().addLong("t").addInt("v").build();
        assertThrows(IllegalArgumentException.class, () -> TumblingAggregate.from(in).batchSize(0));
        assertThrows(IllegalArgumentException.class, () -> TumblingAggregate.from(in).batchSize(-3));
    }
}
