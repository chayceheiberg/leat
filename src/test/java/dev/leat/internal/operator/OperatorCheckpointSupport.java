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

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.internal.checkpoint.Stateful;
import dev.leat.operator.Operator;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

/**
 * Helpers for tests that save an operator, restore it into a new one, and compare what the two send
 * on, as raw batches including the watermark rows that a query's results never show.
 */
final class OperatorCheckpointSupport {

    static final Schema INPUT = Schema.builder().addObject("k", String.class).addDouble("v", true).build();

    sealed interface Step permits Row, Mark {}

    record Row(long ts, String k, Double v) implements Step {}

    record Mark(long time) implements Step {}

    private OperatorCheckpointSupport() {}

    static List<String> render(Batch batch) {
        List<String> lines = new ArrayList<>();
        for (int r = 0; r < batch.count(); r++) {
            StringBuilder sb = new StringBuilder(batch.kind(r) + " " + batch.syncTimes()[r] + " " + batch.otherTimes()[r]);
            if (batch.kind(r) != EventKind.WATERMARK) {
                Schema schema = batch.schema();
                for (int c = 0; c < schema.size(); c++) {
                    sb.append(' ');
                    if (batch.column(c).isNull(r)) {
                        sb.append("null");
                        continue;
                    }
                    sb.append(switch (schema.type(c)) {
                        case LONG -> batch.longColumn(c).values()[r];
                        case INT -> batch.intColumn(c).values()[r];
                        case DOUBLE -> batch.doubleColumn(c).values()[r];
                        case BOOLEAN -> batch.booleanColumn(c).values()[r];
                        case OBJECT -> batch.objectColumn(c).values()[r];
                    });
                }
            }
            lines.add(sb.toString());
        }
        return lines;
    }

    /** Builds an operator whose output goes into {@code into}. */
    static <O extends Operator & Stateful> O rig(Supplier<O> make, List<String> into) {
        O op = make.get();
        op.connect(batch -> {
            into.addAll(render(batch));
            batch.release();
        });
        return op;
    }

    static void apply(Operator op, Step step) {
        Batch batch = Batch.create(INPUT, 1);
        if (step instanceof Row row) {
            int r = batch.add(EventKind.INTERVAL, row.ts(), row.ts() + 1);
            batch.objectColumn(0).values()[r] = row.k();
            if (row.v() == null) {
                batch.column(1).nulls().set(r);
            } else {
                batch.doubleColumn(1).values()[r] = row.v();
            }
        } else {
            batch.add(EventKind.WATERMARK, ((Mark) step).time(), 0);
        }
        op.onBatch(batch);
    }

    /** Rows in time order with a watermark now and then that stays behind the rows still to come. */
    static List<Step> steps(long seed) {
        Random random = new Random(seed);
        List<Step> steps = new ArrayList<>();
        long time = 0;
        for (int i = 0; i < 300; i++) {
            time += random.nextInt(3);
            if (random.nextInt(12) == 0) {
                steps.add(new Mark(time));
            } else {
                steps.add(new Row(time, "k" + random.nextInt(4), random.nextInt(4) == 0 ? null : (double) random.nextInt(50)));
            }
        }
        steps.add(new Mark(Validity.FOREVER));
        return steps;
    }

    static byte[] save(Stateful op) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        op.saveState(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    static void restore(Stateful op, byte[] state) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(state));
        op.restoreState(in);
        assertEquals(0, in.available(), "the whole state is read");
    }

    /** Requires that saving after any step and restoring into a new operator changes nothing downstream. */
    static <O extends Operator & Stateful> void check(Supplier<O> make, List<Step> steps, int stride) throws IOException {
        List<String> expected = new ArrayList<>();
        O whole = rig(make, expected);
        steps.forEach(step -> apply(whole, step));
        for (int split = 0; split <= steps.size(); split += stride) {
            List<String> actual = new ArrayList<>();
            O first = rig(make, actual);
            for (Step step : steps.subList(0, split)) {
                apply(first, step);
            }
            byte[] state = save(first);
            O second = rig(make, actual);
            restore(second, state);
            for (Step step : steps.subList(split, steps.size())) {
                apply(second, step);
            }
            assertEquals(expected, actual, "split at " + split);
        }
    }

    /** Like {@link #check(Supplier, List, int)} over several random step lists. */
    static <O extends Operator & Stateful> void check(Supplier<O> make) throws IOException {
        for (long seed = 1; seed <= 3; seed++) {
            check(make, steps(seed), 11);
        }
    }
}
