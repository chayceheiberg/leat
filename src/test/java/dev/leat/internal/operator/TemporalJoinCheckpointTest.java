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

import static dev.leat.internal.operator.OperatorCheckpointSupport.INPUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.internal.checkpoint.Rows;
import dev.leat.internal.operator.OperatorCheckpointSupport.Mark;
import dev.leat.internal.operator.OperatorCheckpointSupport.Row;
import dev.leat.internal.operator.OperatorCheckpointSupport.Step;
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
import org.junit.jupiter.api.Test;

/** Saving a join and restoring it into a new one changes nothing the join sends on, watermarks included. */
class TemporalJoinCheckpointTest {

    /** A step for one of the join's two inputs. */
    private record Sided(boolean left, Step step) {}

    private static TemporalJoin join() {
        return TemporalJoin.builder(INPUT, INPUT).on("k", "k").within(3).leftPrefix("l_").rightPrefix("r_").build();
    }

    private static TemporalJoin rig(List<String> into) {
        TemporalJoin join = join();
        join.connect(batch -> {
            into.addAll(OperatorCheckpointSupport.render(batch));
            batch.release();
        });
        return join;
    }

    private static void apply(TemporalJoin join, Sided sided) {
        Batch batch = Batch.create(INPUT, 1);
        if (sided.step() instanceof Row row) {
            int r = batch.add(EventKind.INTERVAL, row.ts(), row.ts() + 1);
            batch.objectColumn(0).values()[r] = row.k();
            if (row.v() == null) {
                batch.column(1).nulls().set(r);
            } else {
                batch.doubleColumn(1).values()[r] = row.v();
            }
        } else {
            batch.add(EventKind.WATERMARK, ((Mark) sided.step()).time(), 0);
        }
        (sided.left() ? join.left() : join.right()).onBatch(batch);
    }

    /** Time-ordered rows for both sides, with one side silent for stretches, so rows wait. */
    private static List<Sided> steps(long seed) {
        Random random = new Random(seed);
        List<Sided> steps = new ArrayList<>();
        long time = 0;
        for (int i = 0; i < 400; i++) {
            time += random.nextInt(3);
            boolean silentLeft = i % 100 >= 30 && i % 100 < 50;
            boolean silentRight = i % 100 >= 70;
            boolean left = silentRight || (!silentLeft && random.nextBoolean());
            if (random.nextInt(15) == 0) {
                steps.add(new Sided(left, new Mark(time)));
            } else {
                steps.add(new Sided(left, new Row(time, "k" + random.nextInt(3),
                        random.nextInt(4) == 0 ? null : (double) random.nextInt(50))));
            }
        }
        steps.add(new Sided(true, new Mark(Validity.FOREVER)));
        steps.add(new Sided(false, new Mark(Validity.FOREVER)));
        return steps;
    }

    private static byte[] save(TemporalJoin join) throws IOException {
        return OperatorCheckpointSupport.save(join);
    }

    @Test
    void savingAfterAnyStepAndRestoringChangesNothing() throws IOException {
        for (long seed = 1; seed <= 3; seed++) {
            List<Sided> steps = steps(seed);
            List<String> expected = new ArrayList<>();
            TemporalJoin whole = rig(expected);
            steps.forEach(step -> apply(whole, step));
            assertTrue(expected.size() > 100, "the scenario must produce rows");
            for (int split = 0; split <= steps.size(); split += 7) {
                List<String> actual = new ArrayList<>();
                TemporalJoin first = rig(actual);
                for (Sided step : steps.subList(0, split)) {
                    apply(first, step);
                }
                byte[] state = save(first);
                TemporalJoin second = rig(actual);
                OperatorCheckpointSupport.restore(second, state);
                assertEquals(first.stateSize(), second.stateSize(), "remembered rows, split " + split);
                assertEquals(first.waitingSize(), second.waitingSize(), "waiting rows, split " + split);
                for (Sided step : steps.subList(split, steps.size())) {
                    apply(second, step);
                }
                assertEquals(expected, actual, "seed " + seed + ", split at " + split);
            }
        }
    }

    @Test
    void theScenarioHasRowsWaitingAndRowsRemembered() {
        // Guards the test above: if rows never waited, that part of the state would go untested.
        List<Sided> steps = steps(1);
        TemporalJoin join = rig(new ArrayList<>());
        boolean waiting = false;
        boolean remembered = false;
        for (Sided step : steps) {
            apply(join, step);
            waiting |= join.waitingSize() > 0;
            remembered |= join.stateSize() > 0;
        }
        assertTrue(waiting, "no row ever waited for the other side");
        assertTrue(remembered, "no row was ever remembered");
    }

    @Test
    void aJoinThatHoldsRowsCannotBeRestoredInto() throws IOException {
        TemporalJoin first = rig(new ArrayList<>());
        apply(first, new Sided(true, new Row(1, "a", 1.0)));
        apply(first, new Sided(false, new Row(1, "a", 2.0)));
        apply(first, new Sided(true, new Mark(2)));
        apply(first, new Sided(false, new Mark(2)));
        byte[] state = save(first);
        assertTrue(first.stateSize() > 0);
        assertThrows(IllegalStateException.class, () -> OperatorCheckpointSupport.restore(first, state));
        TemporalJoin waiting = rig(new ArrayList<>());
        apply(waiting, new Sided(true, new Row(1, "a", 1.0)));
        assertThrows(IllegalStateException.class, () -> OperatorCheckpointSupport.restore(waiting, state));
        TemporalJoin marked = rig(new ArrayList<>());
        apply(marked, new Sided(false, new Mark(1)));
        assertThrows(IllegalStateException.class, () -> OperatorCheckpointSupport.restore(marked, state));
    }

    private static byte[] forged(long lastWatermark, int leftStored, int leftPending) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeLong(lastWatermark);
        out.writeLong(0);
        out.writeInt(leftStored);
        out.writeInt(leftPending);
        // An empty right side, so that a count that is wrongly accepted ends in a clean restore.
        out.writeLong(0);
        out.writeInt(0);
        out.writeInt(0);
        return bytes.toByteArray();
    }

    @Test
    void negativeCountsAreRefused() {
        assertThrows(IOException.class, () -> OperatorCheckpointSupport.restore(join(), forged(0, -1, 0)));
        assertThrows(IOException.class, () -> OperatorCheckpointSupport.restore(join(), forged(0, 0, -1)));
    }

    @Test
    void aRememberedRowWithANullKeyIsRefused() throws IOException {
        Schema nullable = Schema.builder().addObject("k", String.class, true).build();
        TemporalJoin join = TemporalJoin.builder(nullable, nullable).on("k", "k").within(3).leftPrefix("l_").rightPrefix("r_").build();
        Batch row = Batch.create(nullable, 1);
        int r = row.add(EventKind.INTERVAL, 1, 2);
        row.column(0).nulls().set(r);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeLong(0);
        out.writeLong(1);
        out.writeInt(1);
        out.writeLong(1);
        Rows.write(out, row, 0);
        IOException e = assertThrows(IOException.class,
                () -> join.restoreState(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
        assertTrue(e.getMessage().contains("null key"), e.getMessage());
    }

    /** Left rows that wait for a silent right input, then right rows that match them, split at {@code at}. */
    private static void waitingRowsAreCarried(int rows, boolean filterEveryThird) throws IOException {
        List<String> expected = new ArrayList<>();
        List<String> actual = new ArrayList<>();
        TemporalJoin whole = rig(expected);
        TemporalJoin first = rig(actual);
        for (TemporalJoin join : List.of(whole, first)) {
            Batch batch = Batch.create(INPUT, rows);
            for (int i = 0; i < rows; i++) {
                int r = batch.add(EventKind.INTERVAL, 1 + i / 100, 2 + i / 100);
                batch.objectColumn(0).values()[r] = "a";
                batch.doubleColumn(1).values()[r] = i;
                if (filterEveryThird && i % 3 == 0) {
                    batch.filtered().set(r);
                }
            }
            join.left().onBatch(batch);
        }
        assertTrue(first.waitingSize() > 0, "the left rows wait for the right input");
        TemporalJoin second = rig(actual);
        OperatorCheckpointSupport.restore(second, save(first));
        assertEquals(first.waitingSize(), second.waitingSize());
        for (TemporalJoin join : List.of(whole, second)) {
            apply(join, new Sided(false, new Row(3, "a", 0.5)));
            apply(join, new Sided(false, new Mark(Validity.FOREVER)));
            apply(join, new Sided(true, new Mark(Validity.FOREVER)));
        }
        assertFalse(expected.isEmpty());
        assertEquals(expected, actual);
    }

    @Test
    void manyWaitingRowsFillSeveralBatchesWhenRestored() throws IOException {
        waitingRowsAreCarried(600, false);
    }

    @Test
    void waitingRowsThatWereFilteredOutStayOut() throws IOException {
        waitingRowsAreCarried(90, true);
    }

    @Test
    void theKindNamesTheOperator() {
        assertEquals("temporal-join", join().kind());
        assertFalse(join().kind().isEmpty());
    }
}
