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
import dev.leat.time.EventKind;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Saving an ingest stage and restoring it into a new one must make no difference to what it sends on:
 * rows, watermarks, late rows and the late count, compared as raw batches.
 */
class IngestCheckpointTest {

    private static final Schema SCHEMA = Schema.builder().addLong("ts").addObject("k", String.class)
            .addDouble("v", true).build();

    private sealed interface Step permits Row, Mark {}

    private record Row(long ts, String k, Double v) implements Step {}

    private record Mark(long time) implements Step {}

    private static final class Capture {
        final List<String> out = new ArrayList<>();
        final List<String> late = new ArrayList<>();

        void add(List<String> into, Batch batch) {
            for (int r = 0; r < batch.count(); r++) {
                StringBuilder sb = new StringBuilder(batch.kind(r) + " " + batch.syncTimes()[r] + " " + batch.otherTimes()[r]);
                if (batch.kind(r) != EventKind.WATERMARK) {
                    sb.append(' ').append(batch.longColumn(0).values()[r]).append(' ')
                            .append(batch.objectColumn(1).values()[r]).append(' ')
                            .append(batch.column(2).isNull(r) ? "null" : batch.doubleColumn(2).values()[r]);
                }
                into.add(sb.toString());
            }
            batch.release();
        }
    }

    private static Ingest ingest(IngestSettings settings, Capture capture) {
        Ingest ingest = new Ingest(SCHEMA, "ts", settings);
        ingest.connect(batch -> capture.add(capture.out, batch));
        ingest.lateOutput(batch -> capture.add(capture.late, batch));
        return ingest;
    }

    private static void apply(Ingest ingest, Step step) {
        Batch batch = Batch.create(SCHEMA, 1);
        if (step instanceof Row row) {
            int r = batch.add(EventKind.INTERVAL, row.ts(), row.ts() + 1);
            batch.longColumn(0).values()[r] = row.ts();
            batch.objectColumn(1).values()[r] = row.k();
            if (row.v() == null) {
                batch.column(2).nulls().set(r);
            } else {
                batch.doubleColumn(2).values()[r] = row.v();
            }
        } else {
            batch.add(EventKind.WATERMARK, ((Mark) step).time(), 0);
        }
        ingest.onBatch(batch);
    }

    private static List<Step> steps(long seed) {
        Random random = new Random(seed);
        List<Step> steps = new ArrayList<>();
        long base = 0;
        for (int i = 0; i < 200; i++) {
            base += random.nextInt(3);
            if (random.nextInt(15) == 0) {
                steps.add(new Mark(base + random.nextInt(10)));
            } else {
                steps.add(new Row(Math.max(0, base - random.nextInt(12)), "k" + random.nextInt(3),
                        random.nextInt(4) == 0 ? null : (double) random.nextInt(50)));
            }
        }
        return steps;
    }

    private static byte[] save(Ingest ingest) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ingest.saveState(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    private static void restore(Ingest ingest, byte[] state) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(state));
        ingest.restoreState(in);
        assertEquals(0, in.available(), "the whole state is read");
    }

    private void checkAt(IngestSettings settings, List<Step> steps, int split, Capture expected, long expectedLate)
            throws IOException {
        Capture actual = new Capture();
        Ingest first = ingest(settings, actual);
        for (Step step : steps.subList(0, split)) {
            apply(first, step);
        }
        byte[] state = save(first);
        // The first stage is lost here; the second carries on into the same capture.
        Ingest second = ingest(settings, actual);
        restore(second, state);
        for (Step step : steps.subList(split, steps.size())) {
            apply(second, step);
        }
        second.close();
        assertEquals(expected.out, actual.out, "output, split at " + split);
        assertEquals(expected.late, actual.late, "late rows, split at " + split);
        assertEquals(expectedLate, second.lateCount(), "late count, split at " + split);
    }

    @Test
    void aRestoredStageSendsOnExactlyWhatAnUninterruptedOneWould() throws IOException {
        for (LatePolicy policy : List.of(LatePolicy.DROP, LatePolicy.SIDE_OUTPUT)) {
            IngestSettings settings = IngestSettings.defaults().withSlack(5).withLatePolicy(policy);
            for (long seed = 1; seed <= 3; seed++) {
                List<Step> steps = steps(seed);
                Capture expected = new Capture();
                Ingest whole = ingest(settings, expected);
                steps.forEach(step -> apply(whole, step));
                whole.close();
                assertEquals(false, whole.lateCount() == 0, "the scenario must have late rows");
                for (int split = 0; split <= steps.size(); split += 7) {
                    checkAt(settings, steps, split, expected, whole.lateCount());
                }
                checkAt(settings, steps, steps.size(), expected, whole.lateCount());
            }
        }
    }

    @Test
    void aStageThatWasClosedByItsSourceStaysClosed() throws IOException {
        Capture capture = new Capture();
        Ingest first = ingest(IngestSettings.defaults(), capture);
        apply(first, new Row(1, "a", 1.0));
        apply(first, new Mark(dev.leat.time.Validity.FOREVER));
        Ingest second = ingest(IngestSettings.defaults(), new Capture());
        restore(second, save(first));
        assertThrows(IllegalStateException.class, () -> apply(second, new Row(2, "a", 1.0)));
    }

    @Test
    void restoringIntoAStageThatAlreadyHoldsRowsIsRefused() throws IOException {
        Ingest first = ingest(IngestSettings.defaults().withSlack(5), new Capture());
        apply(first, new Row(1, "a", 1.0));
        byte[] state = save(first);
        Ingest second = ingest(IngestSettings.defaults().withSlack(5), new Capture());
        apply(second, new Row(1, "a", 1.0));
        assertThrows(IllegalStateException.class, () -> restore(second, state));
    }

    @Test
    void aNegativeRowCountIsRefused() throws IOException {
        byte[] state = save(ingest(IngestSettings.defaults(), new Capture()));
        // With nothing buffered, the last four bytes are the row count.
        state[state.length - 1] = (byte) 0xff;
        state[state.length - 2] = (byte) 0xff;
        state[state.length - 3] = (byte) 0xff;
        state[state.length - 4] = (byte) 0xff;
        Ingest second = ingest(IngestSettings.defaults(), new Capture());
        IOException e = assertThrows(IOException.class, () -> restore(second, state));
        assertEquals(true, e.getMessage().contains("negative"), e.getMessage());
    }

    @Test
    void aTruncatedStateIsAnErrorNotASilentPartialRestore() throws IOException {
        Ingest first = ingest(IngestSettings.defaults().withSlack(50), new Capture());
        for (int i = 0; i < 10; i++) {
            apply(first, new Row(i, "a", 1.0));
        }
        byte[] state = save(first);
        byte[] cut = java.util.Arrays.copyOf(state, state.length - 3);
        Ingest second = ingest(IngestSettings.defaults().withSlack(50), new Capture());
        assertThrows(IOException.class, () -> restore(second, cut));
    }
}
