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

import dev.leat.ingest.IngestSettings;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * How rows are split into batches must never change a query's results, in content or in order.
 * Sessions of different keys can start at the same time, and those must come out in the order
 * their first rows arrived, whichever session happens to close first.
 */
class SessionBatchingTest {

    record Reading(long ts, String sensor, double v) {}

    private static final int[] BATCH_SIZES = {1024, 600, 300, 100, 13, 7, 3, 1};

    private static List<Reading> data(long seed, int count, int jitter) {
        Random random = new Random(seed);
        List<Reading> data = new ArrayList<>();
        long base = 0;
        for (int i = 0; i < count; i++) {
            base += random.nextInt(3);
            data.add(new Reading(Math.max(0, base - random.nextInt(jitter + 1)), "k" + random.nextInt(5),
                    random.nextInt(100)));
        }
        return data;
    }

    private static void sameForEveryBatchSize(List<Reading> data, long slack, String sql) {
        List<String> reference = null;
        for (int batch : BATCH_SIZES) {
            StreamDef def = StreamDef.of("t", Reading.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts")
                    .withIngest(IngestSettings.defaults().withSlack(slack).withBatchSize(batch));
            List<String> out = QueryTestSupport.run(def, Reading.class, data, sql);
            if (reference == null) {
                assertEquals(false, out.isEmpty());
                reference = out;
            } else {
                assertEquals(reference, out, "batch size " + batch);
            }
        }
    }

    @Test
    void sessionsOfDifferentKeysThatStartTogetherComeOutInTheOrderTheirRowsArrived() {
        for (long seed = 1; seed <= 5; seed++) {
            sameForEveryBatchSize(data(seed, 500, 0), 0,
                    "SELECT sensor, COUNT(*) AS n, window_start AS s FROM t GROUP BY sensor, SESSION(3ms)");
        }
    }

    @Test
    void theSameHoldsWithDisorderAndSlack() {
        for (long seed = 1; seed <= 3; seed++) {
            sameForEveryBatchSize(data(seed, 500, 12), 12,
                    "SELECT sensor, COUNT(*) AS n, SUM(v) AS s, window_start AS w FROM t GROUP BY sensor, SESSION(4ms)");
        }
    }

    @Test
    void aSessionWaitsForAnOpenOneThatStartedAtTheSameTimeBeforeIt() {
        // Keys a and b both start at 10. a's session closes first (its second event is 20, past the
        // gap), while b's is still open, yet b's came first, so it must go out first.
        List<Reading> data = List.of(new Reading(10, "b", 1), new Reading(10, "a", 2), new Reading(12, "b", 3),
                new Reading(20, "a", 4), new Reading(22, "b", 5), new Reading(40, "a", 6));
        assertEquals(List.of("b/2/10", "a/1/10", "a/1/20", "b/1/22", "a/1/40"),
                QueryTestSupport.run(Reading.class, data,
                        "SELECT sensor, COUNT(*) AS n, window_start AS w FROM t GROUP BY sensor, SESSION(5ms)"));
    }
}
